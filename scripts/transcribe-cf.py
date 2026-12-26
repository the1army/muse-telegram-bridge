#!/usr/bin/env python3
"""Cloudflare Workers AI speech-to-text for Telegram bridge voice messages.

Primary path; local faster-whisper
(transcribe-voice.py) stays as fallback. Audio goes only to the owner's own
Cloudflare account; the shared STT secret is read from the mode-600
secret.local.json beside the STT worker and sent as a header.

Usage: python3 transcribe-cf.py <audio-file> [--language fa]
Audio format contract: ffmpeg-normalize to 16kHz mono WAV, then send that
WAV as a base64 string in JSON field "audio". Raw bytes, numeric arrays,
data URIs, or the original OGG must not be sent (live failure: HTTP 500 on
both attempts; same real file returned HTTP 200 in 3.57s after this fix).
Prints transcript to stdout, timing/model to stderr.
"""
import argparse
import base64
import json
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import os


WORKER_URL = os.environ.get(
    "STT_WORKER_URL", "https://muse-stt.<your-subdomain>.workers.dev")
SECRET_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           "stt-worker", "secret.local.json")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("audio")
    ap.add_argument("--language", default="fa")
    args = ap.parse_args()

    t0 = time.time()
    # Normalize to 16kHz mono wav so any Telegram voice format works.
    with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tmp:
        wav = tmp.name
    try:
        subprocess.run(
            ["ffmpeg", "-y", "-v", "error", "-i", args.audio,
             "-ar", "16000", "-ac", "1", "-c:a", "pcm_s16le", wav],
            check=True, timeout=10)
        with open(wav, "rb") as f:
            audio_b64 = base64.b64encode(f.read()).decode()
    finally:
        os.unlink(wav)

    payload = json.dumps({
        "audio": audio_b64,
        "task": "transcribe",
        "language": args.language,
        "vad_filter": True,
    }).encode()
    import json as _json
    secret = _json.load(open(SECRET_FILE))["STT_SECRET"]
    req = urllib.request.Request(WORKER_URL + "/transcribe",
                                 data=payload, method="POST")
    req.add_header("Content-Type", "application/json")
    req.add_header("x-stt-secret", secret)
    req.add_header("User-Agent", "muse-telegram-bridge/1.0")
    try:
        resp = urllib.request.urlopen(req, timeout=15)
        out = json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")[:800]
        print(f"[cf-stt] HTTP {e.code}: {body}", file=sys.stderr)
        return 2
    except Exception as e:
        print(f"[cf-stt] request failed: {e}", file=sys.stderr)
        return 2

    text = (out.get("text") or "").strip()
    if not text:
        print(f"[cf-stt] empty transcript: {json.dumps(out)[:500]}",
              file=sys.stderr)
        return 3
    print(text)
    print(f"[cf-stt] model={out.get('model')} elapsed={time.time()-t0:.1f}s",
          file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
