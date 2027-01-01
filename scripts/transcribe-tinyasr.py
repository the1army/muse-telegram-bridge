#!/usr/bin/env python3
"""Resident TinyASR (en-fa) speech-to-text for the Telegram bridge (1.6.0).

Primary STT since 1.6.0: the Telegram TinyASR INT4 model runs locally and
resident (loaded once, ~46MB RAM), so a typical voice transcribes in
~0.3s instead of ~3s via Cloudflare Whisper, and audio never leaves the
machine. Cloudflare (transcribe_cf.py) stays as fallback.

Modes:
  --serve          run the resident service on state/tinyasr.sock
                   (single instance via flock; listener supervisor
                   thread restarts it if it exits)
  <audio-file>     client: send path to the service, print transcript
                   to stdout, timing to stderr. Auto-starts the service
                   (detached) if the socket is dead, waiting for load.

Install beside listener.py:
  python3 -m venv .venv-stt
  .venv-stt/bin/pip install tinyasr==0.2.0
(pulls av>=19.0.2,<20 and platformdirs>=4,<5; ffmpeg on PATH is needed
for the Cloudflare/faster-whisper fallbacks). GPL-3.0-or-later.
The en-fa model (30,111,631 bytes, sha256
026ec5da9f9eede7619f2c18e1fe2766a389dd6368f998572d2edc7cb9e36411) and
Silero VAD (1,936,861 bytes) auto-download on first run, SHA-256
verified, into ~/.cache/tinyasr/ from:
  https://raw.githubusercontent.com/dkaraush/tinyasr/b96f6cd1c8d98f86b74098f58cad70a89b64b7c6/models/en-fa.tzf.gz
  https://raw.githubusercontent.com/dkaraush/tinyasr/b96f6cd1c8d98f86b74098f58cad70a89b64b7c6/models/silero_vad.onnx.gz
Mirror: https://huggingface.co/TelegramMessenger/TinyASR/resolve/main/models/en-fa.tzf.gz
Warm/test: .venv-stt/bin/python scripts/transcribe-tinyasr.py --ping Model name via BRIDGE_TINYASR_MODEL (default
en-fa, the fastest/most accurate on the owner's colloquial voices in
the 2026-12-28 paired test: 12.1x faster than Cloudflare).
"""
import argparse
import fcntl
import json
import os
import socket
import threading
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
def _default_state():
    # $BRIDGE_DIR/state (1.9.24), never scripts/state: explicit
    # BRIDGE_STATE_DIR, else the queue dir, else ../state when this
    # file lives in scripts/, else ./state beside it.
    if os.environ.get("BRIDGE_STATE_DIR"):
        return os.environ["BRIDGE_STATE_DIR"]
    if os.environ.get("QUEUE_PATH"):
        return os.path.dirname(os.path.abspath(os.environ["QUEUE_PATH"]))
    if os.path.basename(HERE) == "scripts":
        return os.path.join(os.path.dirname(HERE), "state")
    return os.path.join(HERE, "state")
STATE = _default_state()
SOCK = os.environ.get("BRIDGE_TINYASR_SOCK", os.path.join(STATE, "tinyasr.sock"))
MODEL_NAME = os.environ.get("BRIDGE_TINYASR_MODEL", "en-fa")


def _venv_python():
    for cand in (os.path.join(HERE, ".venv-stt", "bin", "python"),
                 os.path.join(os.path.dirname(HERE), ".venv-stt", "bin", "python")):
        if os.path.exists(cand):
            return cand
    return sys.executable


def serve() -> int:
    os.makedirs(STATE, exist_ok=True)
    lock = open(os.path.join(STATE, "tinyasr.lock"), "a+")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("[tinyasr] another service is running; exiting", flush=True)
        return 0
    t0 = time.time()
    from tinyasr import Model
    model = Model(MODEL_NAME, threads=4)
    print(f"[tinyasr] model {MODEL_NAME} loaded in {time.time()-t0:.2f}s",
          flush=True)
    try:
        os.unlink(SOCK)
    except OSError:
        pass
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(SOCK)
    os.chmod(SOCK, 0o600)
    srv.listen(8)
    print(f"[tinyasr] serving on {SOCK}", flush=True)
    model_lock = threading.Lock()
    def handle(conn):
        with conn:
            try:
                conn.settimeout(90)
                data = b""
                deadline = time.time() + 10
                while not data.endswith(b"\n"):
                    if len(data) > 65536 or time.time() > deadline:
                        return
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data += chunk
                req = json.loads(data.decode() or "{}")
                if req.get("ping"):
                    conn.sendall(b'{"ok":true,"model":"' +
                                 MODEL_NAME.encode() + b'"}\n')
                    return
                path = req["path"]
                if not isinstance(path, str) or not os.path.isfile(path) \
                        or os.path.getsize(path) > 25 * 1024 * 1024:
                    conn.sendall(b'{"ok":false,"error":"bad audio file"}\n')
                    return
                t1 = time.time()
                with model_lock:
                    result = model.transcribe(path, language=req.get("language", "fa"))
                text = (getattr(result, "text", "") or "").strip()
                conn.sendall((json.dumps(
                    {"ok": bool(text), "text": text, "model": MODEL_NAME,
                     "elapsed": round(time.time() - t1, 3)},
                    ensure_ascii=False) + "\n").encode())
            except Exception as e:
                try:
                    conn.sendall((json.dumps(
                        {"ok": False, "error": f"{type(e).__name__}: {e}"[:300]},
                        ensure_ascii=False) + "\n").encode())
                except Exception:
                    pass
    while True:
        conn, _ = srv.accept()
        threading.Thread(target=handle, args=(conn,), daemon=True).start()

def _request(payload: dict, timeout: float) -> dict:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        s.connect(SOCK)
        s.sendall((json.dumps(payload) + "\n").encode())
        data = b""
        while not data.endswith(b"\n"):
            chunk = s.recv(65536)
            if not chunk:
                break
            data += chunk
    return json.loads(data.decode())


def ensure_service(wait_s: float = 20.0) -> bool:
    try:
        return bool(_request({"ping": True}, 2).get("ok"))
    except Exception:
        pass
    os.makedirs(STATE, exist_ok=True)
    logf = open(os.path.join(STATE, "tinyasr.log"), "ab")
    subprocess.Popen([_venv_python(), os.path.abspath(__file__), "--serve"],
                     stdout=logf, stderr=logf, start_new_session=True)
    deadline = time.time() + wait_s
    while time.time() < deadline:
        try:
            if _request({"ping": True}, 2).get("ok"):
                return True
        except Exception:
            time.sleep(0.25)
    return False


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("audio", nargs="?")
    ap.add_argument("--language", default="fa")
    ap.add_argument("--serve", action="store_true")
    ap.add_argument("--ping", action="store_true")
    args = ap.parse_args()
    if args.serve:
        return serve()
    if args.ping:
        ok = ensure_service()
        print(json.dumps({"ok": ok, "model": MODEL_NAME}))
        return 0 if ok else 2
    if not args.audio:
        ap.error("audio file required")
    t0 = time.time()
    if not ensure_service():
        print("[tinyasr] service did not start", file=sys.stderr)
        return 2
    try:
        out = _request({"path": os.path.abspath(args.audio),
                        "language": args.language}, 30)
    except Exception as e:
        print(f"[tinyasr] request failed: {e}", file=sys.stderr)
        return 2
    text = (out.get("text") or "").strip()
    if not out.get("ok") or not text:
        print(f"[tinyasr] empty/failed: {out.get('error', 'empty transcript')}",
              file=sys.stderr)
        return 3
    print(text)
    print(f"[tinyasr] model={out.get('model')} "
          f"elapsed={time.time()-t0:.2f}s service={out.get('elapsed')}s",
          file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
