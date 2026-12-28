#!/usr/bin/env python3
"""Send a Telegram message/file as the bridge bot.

Usage:
  TELEGRAM_CRED=custom.telegram-bridge python3 scripts/send-telegram.py text <chat_id> [--for <message_id>] <text>
  TELEGRAM_CRED=custom.telegram-bridge python3 scripts/send-telegram.py file <chat_id> [--for <message_id>] <path> <caption...>

Exactly-once: the final reply to an incoming message MUST carry
--for <that message_id> (one final bubble; interim progress only via
`status` edits; max id for a batch, <id>-file for an attachment sent
alongside, a unique token for proactive messages). A second send with
the same --for — e.g. a duplicate worker wake answering the same
message — is refused under a file lock held across check+send+record
(REPLIED_PATH, default ./telegram-replied.jsonl). Text/file WITHOUT
--for is refused outright: inferring the id from STATUS_PATH would
misattribute a stale duplicate worker's late send to whatever newer
message is live by then, deliver the old answer again, and block the
new message's real reply. `status` accepts --for too; a stale worker
whose message is no longer live then no-ops instead of overwriting the
newer message's status. If no live status exists (e.g. a file was sent
first and work continues), `status --for <id>` recreates a fresh status
for that id — unless the final reply for that id already went out or a
newer message was already answered (a stale worker then no-ops instead
of leaving a stray bubble). A file send REQUIRES a caption: the
file+caption is the one final answer bubble, and a captionless file is
refused outright, because it would force a second text bubble after it.

Token stays in Muse Secure Vault; this script only uses its surrogate
URL segment via TELEGRAM_CRED. Raw token never in env, code or chat.

Typing: `typing <chat_id> [seconds]` arms TYPING_PATH (default
./telegram-typing.json, shared with listener.py) and starts the
standalone typing_refresher.py process; together with the listener's
typing_watcher thread it refreshes the typing indicator every 3s and
resumes it after a listener restart, until the reply is sent or the
expiry (15-minute backstop) passes. Every successful `status` edit also
renews the expiry and revives the refresher, so typing cannot die
mid-work on a long task. `typing-stop <chat_id>` disarms it. Sending
text or a file deletes TYPING_PATH first, so typing stops the moment
the reply goes out. Only arm typing while actively working on the
user's message, never when idle.

Live status: listener.py/worker send an editable status message inside the
chat and record it in STATUS_PATH (default ./telegram-status.json, shared).
`status <chat_id> --for <id> <text>` edits it to say exactly what is
happening now (recreating it first if none is live and the reply has
not gone out yet); sending text/file deletes it so no stale status
remains. `delete
<chat_id> <message_id>` deletes a status message by id (sleep path, where
the id comes from the queue row's status_message_id).
"""
import fcntl
import json
import mimetypes
import os
import subprocess
import sys
import time
import urllib.request
import uuid


# Token never appears here: it lives in Muse Secure Vault as a custom API
# connection (host api.telegram.org, path template /bot{}) and the egress
# proxy swaps the surrogate segment for the real token. TELEGRAM_CRED is
# the connection id the owner created, e.g. custom.telegram-bridge.
# Never put the raw bot token in env, files, chat or logs.
import sys as _sys
_sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
from dynamic_credentials import dynamic_credential_entry, ensure_allowed_url, read_json_response

TELEGRAM_CRED = os.environ.get("TELEGRAM_CRED", "custom.telegram-bridge")
TELEGRAM_HOST = "api.telegram.org"


def api_url(method):
    surrogate = str(dynamic_credential_entry(TELEGRAM_CRED)["surrogate"]).strip()
    url = f"https://{TELEGRAM_HOST}/bot{surrogate}/{method}"
    ensure_allowed_url(url, [TELEGRAM_HOST])
    return url


TYPING_PATH = os.environ.get("TYPING_PATH", "./telegram-typing.json")
STATUS_PATH = os.environ.get("STATUS_PATH", "./telegram-status.json")
REPLIED_PATH = os.environ.get("REPLIED_PATH", "./telegram-replied.jsonl")


def call(method, payload=None, files=None):
    url = api_url(method)
    if files:
        boundary = uuid.uuid4().hex
        body = b""
        for k, v in (payload or {}).items():
            body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                     f'name="{k}"\r\n\r\n{v}\r\n').encode()
        for field, path in files.items():
            name = os.path.basename(path)
            ctype = mimetypes.guess_type(name)[0] or "application/octet-stream"
            body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                     f'name="{field}"; filename="{name}"\r\n'
                     f"Content-Type: {ctype}\r\n\r\n").encode()
            body += open(path, "rb").read() + b"\r\n"
        body += f"--{boundary}--\r\n".encode()
        req = urllib.request.Request(url, data=body, method="POST", headers={
            "Content-Type": f"multipart/form-data; boundary={boundary}"})
    else:
        req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                     method="POST",
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return read_json_response(r)


def ensure_refresher():
    """Start typing_refresher.py if not already running (TYPING_PATH +
    ".lock" held = running; a duplicate spawn would just exit)."""
    try:
        parent = os.path.dirname(os.path.abspath(TYPING_PATH))
        os.makedirs(parent, exist_ok=True)
        spawn = False
        with open(TYPING_PATH + ".lock", "a+") as probe:
            try:
                fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                spawn = True
                fcntl.flock(probe, fcntl.LOCK_UN)
            except OSError:
                pass
        if spawn:
            here = os.path.dirname(os.path.abspath(__file__))
            with open(TYPING_PATH + ".log", "a") as logf:
                subprocess.Popen(
                    [sys.executable,
                     os.path.join(here, "typing_refresher.py")],
                    stdout=logf, stderr=logf,
                    stdin=subprocess.DEVNULL, start_new_session=True,
                    env=os.environ.copy())
    except Exception:
        pass


def _for_replied(for_id):
    """True when the final reply for this id is already recorded
    (1.2.3): status/typing for a replied id must never resurrect."""
    if for_id is None:
        return False
    done, through = _replied_done(REPLIED_PATH)
    return _is_done(for_id, done, through)


def _sweep_orphans(chat_id, through_id=None):
    """Orphan sweep (1.2.3): delete typing/status indicators whose
    message is replied or at/below through_id (the final reply just
    sent/refused as duplicate). A newer message's indicators survive.
    Returns the number of indicator files removed."""
    through = None
    if through_id is not None:
        base = str(through_id).removesuffix("-file")
        if base.isdigit():
            through = int(base)
    swept = 0
    for path, key in ((TYPING_PATH, "message_id"),
                      (STATUS_PATH, "for_message_id")):
        try:
            info = json.load(open(path))
        except Exception:
            continue
        mid = info.get(key)
        if mid is None:
            if through_id is None:
                continue
        else:
            base = str(mid).removesuffix("-file")
            if not base.isdigit():
                continue
            if not (_for_replied(base) or (through is not None
                                           and int(base) <= through)):
                continue
        if path == STATUS_PATH and info.get("status_message_id"):
            try:
                call("deleteMessage",
                     {"chat_id": chat_id,
                      "message_id": info["status_message_id"]})
            except Exception:
                pass
        try:
            os.unlink(path)
            swept += 1
        except OSError:
            pass
    return swept


def renew_typing(chat_id, for_id, seconds=900):
    """Extend typing while work is provably ongoing.

    Called on every successful live-status edit: updating status means
    the agent is still working, so push TYPING_PATH's expiry out and
    revive the refresher if it died. Without this, typing expired
    minutes after the incoming message (or died with a reaped refresher)
    and never came back during long work. If the flag already expired
    and was deleted, a successful status edit is proof of ongoing work,
    so re-arm it fresh for this message. Only ever for this
    chat/message, and only on a status edit — an idle bot still never
    shows "typing...". Expiry is a 15-minute backstop (matching the
    claimed-batch recovery window), not the normal stop: the reply
    deletes the flag the moment it lands."""
    if _for_replied(for_id):
        _sweep_orphans(chat_id, for_id)
        return False
    try:
        try:
            info = json.load(open(TYPING_PATH))
        except Exception:
            info = {"chat_id": int(chat_id),
                    "message_id": int(for_id) if str(for_id).isdigit()
                    else None}
        if str(info.get("chat_id")) != str(chat_id):
            return
        if (for_id is not None and info.get("message_id") is not None
                and str(info.get("message_id")) != str(for_id)):
            return
        info["expires"] = int(time.time()) + seconds
        tmp = TYPING_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump(info, f)
        os.replace(tmp, TYPING_PATH)
    except Exception:
        return False
    ensure_refresher()
    return True


def disarm_typing():
    try:
        os.unlink(TYPING_PATH)
    except OSError:
        pass


def clear_status(chat_id, for_id=None):
    """Orphan sweep on the final reply (1.2.3): delete typing/status
    for this or any older/replied message; a newer incoming message's
    indicators must survive an older reply landing after it."""
    _sweep_orphans(chat_id, for_id)



def _reply_wants_voice(for_id):
    """1.2.5: incoming voice/audio or explicit voice ask => voice reply.
    Scans claimed/queue/processing batch containing for_id (max id), so a
    text command from the model is auto-converted; TTS failure falls back
    to text with same --for (exactly once)."""
    base=str(for_id).removesuffix("-file")
    if not base.isdigit(): return False
    target=int(base); state=os.path.join(HERE,"state")
    import glob as _g, re as _re
    pats=[os.path.join(state,"claimed-*.jsonl"),os.path.join(state,"queue.jsonl"),os.path.join(state,"processing-*.jsonl")]
    files=[]
    for p in pats: files+=_g.glob(p)
    files=sorted(files,key=lambda p:os.path.getmtime(p),reverse=True)[:80]
    ask=_re.compile(r"(با صدا|صوتی جواب|ویس بده|ویس بفرست|صداتو بفرست|reply (?:with )?voice|voice reply)",_re.I)
    for path in files:
        try: rows=[json.loads(l) for l in open(path) if l.strip()]
        except Exception: continue
        ids=[r.get("message_id") for r in rows if isinstance(r.get("message_id"),int)]
        if target not in ids: continue
        # only batch whose max is target, or single; older processing ignored if newer batch contains? claimed first
        if ids and max(ids)!=target and "claimed-" not in path and "queue" not in path: continue
        for r in rows:
            if r.get("attachment") in ("voice","audio"): return True
            if ask.search((r.get("text") or "")+" "+(r.get("transcript") or "")): return True
        return False
    return False

def _replied_done(path):
    """Done ids plus compaction sentinel (1.1.1): numeric ids at or
    below __compacted_through__ are already answered/cancelled."""
    done=set(); through=0
    try:
        for line in open(path):
            if not line.strip(): continue
            rec=json.loads(line); key=str(rec.get("for"))
            if key=="__compacted_through__": through=max(through,int(rec.get("through") or 0))
            else: done.add(key)
    except Exception: pass
    return done,through
def _is_done(for_id,done,through):
    key=str(for_id); base=key[:-5] if key.endswith("-file") else key
    return key in done or (base.isdigit() and int(base)<=through)
def _attempts_path(replied_path):
    return os.path.join(os.path.dirname(os.path.abspath(replied_path)), "send-attempts.jsonl")
def _read_attempts(replied_path, for_id):
    rows=[]
    try:
        for line in open(_attempts_path(replied_path)):
            if line.strip():
                r=json.loads(line)
                if str(r.get("for"))==str(for_id): rows.append(r)
    except Exception: pass
    return rows
def _record_attempt(replied_path, for_id, state):
    path=_attempts_path(replied_path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path,"a") as f:
        f.write(json.dumps({"for":for_id,"ts":int(time.time()),"state":state})+"\n")
        f.flush(); os.fsync(f.fileno())

HERE = os.path.dirname(os.path.abspath(__file__))

def _mana_dir():
    cands = [os.environ.get("BRIDGE_TTS_MANA_DIR"),
             os.path.join(HERE, "state", "tts", "tiny-ava"),
             os.path.join(HERE, "..", "state", "tts", "tiny-ava")]
    for c in cands:
        if c and os.path.isfile(os.path.join(c, "tiny-ava-v2.onnx")):
            return c
    return None

def _mana_wav(text):
    """Mana (tiny-ava v2 voice 2, real studio FA female, CC BY 4.0,
    Powered by tiny-ava (Mehdi Allahyari / OncillaAI)) local synthesis.
    Persian G2P (persian-g2p-tiny, MIT) + tiny-ava ONNX, fully offline.
    Returns wav bytes (24kHz mono). Raises on failure."""
    import re as _re
    base = _mana_dir()
    if not base:
        raise RuntimeError("mana model not found (state/tts/tiny-ava)")
    try:
        import numpy as _np, onnxruntime as _ort
    except ImportError:
        # Re-exec this file under .venv-tts (has onnxruntime) in hidden mode.
        for cand in (os.path.join(HERE, ".venv-tts", "bin", "python"),
                     os.path.join(HERE, "..", ".venv-tts", "bin", "python")):
            if os.path.isfile(cand):
                r = subprocess.run([cand, os.path.abspath(__file__), "--mana-synth"],
                                   input=text.encode(), capture_output=True, timeout=180)
                if r.returncode == 0 and len(r.stdout) > 44:
                    return r.stdout
                raise RuntimeError("mana synth failed: " + r.stderr.decode()[-200:])
        raise RuntimeError("onnxruntime not available (.venv-tts)")
    meta = json.load(open(os.path.join(base, "tiny-ava-v2.json")))
    sym = {s: i for i, s in enumerate(meta["symbols"])}
    phones = set(meta["symbols"][17:]); vowels = set(meta["symbols"][46:])
    char_map = {"ي": "ی", "ى": "ی", "ك": "ک", "ة": "ه", "ۀ": "ه", "أ": "ا",
                "إ": "ا", "ٱ": "ا", "ـ": "", "​": "", "‍": "", "﻿": "",
                " ": " ", "،": ",", "؟": "?", "؛": ";", "«": '"', "»": '"'}
    s = "".join(char_map.get(c, c) for c in text)
    s = _re.sub(r"[ً-ٍْ-ٰٟ]", "", s)
    s = _re.sub(r"\s+", " ", s).strip()
    if s and s[-1] not in ".!?…,;:":
        s += "."
    enc = _ort.InferenceSession(os.path.join(base, "g2p", "g2p_encoder.onnx"),
                                providers=["CPUExecutionProvider"])
    dec = _ort.InferenceSession(os.path.join(base, "g2p", "g2p_decoder.onnx"),
                                providers=["CPUExecutionProvider"])
    repr1 = {"a": "a", "A": "ɑ", "e": "e", "o": "o", "i": "i", "u": "u",
             "p": "p", "b": "b", "t": "t", "d": "d", "k": "k", "g": "ɡ",
             "q": "q", "?": "ʔ", "f": "f", "v": "v", "s": "s", "z": "z",
             "S": "ʃ", "Z": "ʒ", ";": "ʒ", "x": "x", "h": "h", "C": "tʃ",
             "j": "dʒ", "m": "m", "n": "n", "l": "l", "r": "r", "y": "j"}
    def g2p(clause):
        ids = _np.array([[b + 3 for b in clause.encode()] + [1]], dtype=_np.int64)
        attn = _np.ones_like(ids)
        hidden = enc.run(None, {"input_ids": ids, "attention_mask": attn})[0]
        dec_ids = [0]
        for _ in range(256):
            logits = dec.run(None, {
                "decoder_input_ids": _np.array([dec_ids], dtype=_np.int64),
                "encoder_hidden_states": hidden,
                "encoder_attention_mask": attn})[0]
            best = int(_np.argmax(logits[0, -1]))
            if best == 1:
                break
            dec_ids.append(best)
        return bytes(i - 3 for i in dec_ids[1:] if 3 <= i <= 258).decode("utf-8", "ignore").strip()
    def words_of(repr_text):
        out = []
        for raw in repr_text.split():
            m = _re.match(r"^(.*?)-(ye|e)$", raw)
            stem = (m.group(1) if m and m.group(1) else raw).replace("-", "")
            ez = m.group(2) if m and m.group(1) else ""
            if len(stem) >= 2 and stem[0] == "?" and stem[1] in "aAeoiu":
                stem = stem[1:]
            ph, i = [], 0
            while i < len(stem):
                if stem[i:i+2] == "zh":
                    ph.append(["ʒ", 0]); i += 2; continue
                ipa = repr1.get(stem[i])
                if ipa:
                    ph.append([ipa, 0])
                i += 1
            for j in range(len(ph) - 1, -1, -1):
                if ph[j][0] in vowels:
                    ph[j][1] = 1; break
            for ch in ez:
                ipa = repr1.get(ch)
                if ipa:
                    ph.append([ipa, 2 if ipa in vowels else 0])
            if ph:
                out.append(ph)
        return out
    # Split long text into clauses so G2P/TTS stay in range.
    clauses = [c.strip() for c in _re.split(r"(?<=[.!?…])\s+", s) if c.strip()] or [s]
    chunks = []
    for clause in clauses:
        while len(clause) > 160:
            cut = clause.rfind("،", 0, 160)
            if cut < 40:
                cut = clause.rfind(" ", 0, 160)
            if cut < 40:
                break
            chunks.append(clause[:cut + 1]); clause = clause[cut + 1:].strip()
        if clause:
            chunks.append(clause)
    tts = _ort.InferenceSession(os.path.join(base, "tiny-ava-v2.onnx"),
                                providers=["CPUExecutionProvider"])
    audios = []
    for clause in chunks:
        toks, stress = [sym["<bos>"]], [0]
        for piece in _re.split(r"([,.!?;:…])", clause):
            piece = piece.strip()
            if not piece:
                continue
            if piece in ",.!?;:…" and piece in sym:
                if toks[-1] != sym[piece]:
                    toks.append(sym[piece]); stress.append(0)
                continue
            fa = "".join(c for c in piece if "؀" <= c <= "ۿ" or c in " ‌")
            if not fa.strip():
                continue
            for w in words_of(g2p(fa.strip())):
                if meta["symbols"][toks[-1]] in phones:
                    toks.append(sym["<sp>"]); stress.append(0)
                for ph, lvl in w:
                    toks.append(sym.get(ph, sym["<unk>"]))
                    stress.append(lvl if ph in phones else 0)
        toks.append(sym["<eos>"]); stress.append(0)
        if not any(meta["symbols"][t] in phones for t in toks):
            continue
        audio = tts.run(None, {
            "tokens": _np.array([toks], dtype=_np.int64),
            "stress": _np.array([stress], dtype=_np.int64),
            "voice": _np.array([2], dtype=_np.int64),
            "speed": _np.array([1.0], dtype=_np.float32),
            "pitch_shift": _np.array([0.0], dtype=_np.float32),
            "pitch_range": _np.array([1.05], dtype=_np.float32)})[0]
        audios.append(_np.asarray(audio).reshape(-1).astype(_np.float32))
        audios.append(_np.zeros(2400, dtype=_np.float32))
    if not audios:
        raise RuntimeError("mana produced no audio")
    wav = _np.concatenate(audios)
    peak = float(_np.max(_np.abs(wav))) or 1.0
    if peak > 0.99:
        wav = wav / peak * 0.99
    import io, wave as _wave
    buf = io.BytesIO()
    with _wave.open(buf, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(24000)
        w.writeframes((wav * 32767).astype(_np.int16).tobytes())
    return buf.getvalue()


VOICE_FALLBACK_STATUS = "⏳ سقف صدای جمینی پر شده؛ با صدای پشتیبان مانا جواب می‌دهم…"
_GEMINI_STYLE = ("این متن را به فارسی روان و خودمونی، گرم و احساسی و طبیعی بخون؛ "
    "احساس متن (شادی و خنده، غم، عشق و محبت، نگرانی، شیطنت، خستگی، هیجان یا آرامش) "
    "رو توی لحنت نشون بده و رباتی و کتابی نخون. فقط متن زیر را بخون:\n")

def _spoken_text(text):
    """Lexical fixes proven 2026-12-28: ویس/متن mispronounced by all engines."""
    import re as _re
    s = text
    s = _re.sub(r"ویس‌?ت", "پیام صوتیت", s)
    s = _re.sub(r"\bویس\b", "پیام صوتی", s)
    s = _re.sub(r"\bمتنیه\b", "نوشتاریه", s)
    s = _re.sub(r"\bمتنی\b", "نوشتاری", s)
    s = _re.sub(r"\bمتن\b", "نوشته", s)
    return s

def _gemini_connectors():
    raw = os.environ.get("BRIDGE_GEMINI_CONNECTORS",
        "custom.gemini-tts,custom.gemini-tts-2,custom.gemini-tts-3")
    return [c.strip() for c in raw.split(",") if c.strip()]

def _gemini_quota_path():
    return os.path.join(HERE, "state", "tts", "gemini-quota.json")

def _gemini_exhausted(conn):
    import datetime as _dt
    try:
        data = json.load(open(_gemini_quota_path()))
    except Exception:
        return False
    return data.get(conn) == _dt.date.today().isoformat()

def _gemini_mark_exhausted(conn):
    import datetime as _dt
    path = _gemini_quota_path()
    try:
        data = json.load(open(path))
    except Exception:
        data = {}
    data[conn] = _dt.date.today().isoformat()
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f)
        os.replace(tmp, path)
    except Exception:
        pass

def _gemini_wav(text, conn):
    """Gemini Aoede female (1.3.0) via a Secure-Vault connector surrogate.
    The key never appears in code/env/log; dynamic_credentials attaches an
    hsurr: surrogate swapped only for generativelanguage.googleapis.com."""
    import base64 as _b64, sys as _sys
    if "/opt/muse/skills/custom-connector-setup/bin" not in _sys.path:
        _sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
    from dynamic_credentials import add_surrogate_to_request, read_json_response
    model = os.environ.get("BRIDGE_GEMINI_MODEL", "gemini-3.1-flash-tts-preview")
    voice = os.environ.get("BRIDGE_GEMINI_VOICE", "Aoede")
    payload = {"contents": [{"parts": [{"text": _GEMINI_STYLE + _spoken_text(text)}]}],
        "generationConfig": {"responseModalities": ["AUDIO"],
            "speechConfig": {"voiceConfig": {"prebuiltVoiceConfig": {"voiceName": voice}}}}}
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
    req = urllib.request.Request(url, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    add_surrogate_to_request(req, conn, allowed_hosts=["generativelanguage.googleapis.com"])
    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a):
            raise RuntimeError("redirect refused")
    try:
        with urllib.request.build_opener(_NoRedirect()).open(req, timeout=120) as r:
            data = read_json_response(r)
    except urllib.error.HTTPError as e:
        if e.code == 429:
            _gemini_mark_exhausted(conn)
        raise RuntimeError(f"gemini {conn} HTTP {e.code}")
    parts = data["candidates"][0]["content"]["parts"]
    inline = next(p.get("inlineData") or p.get("inline_data") for p in parts
                  if p.get("inlineData") or p.get("inline_data"))
    mime = inline.get("mimeType") or inline.get("mime_type") or ""
    pcm = _b64.b64decode(inline["data"])
    if mime.startswith("audio/wav") or pcm[:4] == b"RIFF":
        return pcm
    rate = 24000
    for tok in mime.replace(";", " ").split():
        if tok.startswith("rate="):
            try: rate = int(tok[5:])
            except Exception: pass
    import io, wave as _wave
    buf = io.BytesIO()
    with _wave.open(buf, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(rate)
        w.writeframes(pcm)
    return buf.getvalue()

def _wav_to_ogg(wav_bytes):
    import shutil as _sh, tempfile as _tf
    if not _sh.which("ffmpeg"):
        raise RuntimeError("ffmpeg required for ogg/opus voice")
    with _tf.TemporaryDirectory() as _td:
        _wav = os.path.join(_td, "v.wav"); _ogg = os.path.join(_td, "v.ogg")
        open(_wav, "wb").write(wav_bytes)
        _r = subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", _wav,
            "-codec:a", "libopus", "-b:a", "32k", _ogg],
            capture_output=True, timeout=60)
        if _r.returncode == 0 and os.path.isfile(_ogg) and os.path.getsize(_ogg) > 0:
            return open(_ogg, "rb").read()
    raise RuntimeError("ffmpeg ogg conversion failed")

def synthesize_voice(text, on_fallback_notice=None):
    """Persian TTS -> ogg/opus. Default (1.3.0): Gemini Aoede female,
    emotional colloquial style, rotating up to 3 Secure-Vault keys
    (BRIDGE_GEMINI_CONNECTORS); a 429 marks that key exhausted for today
    and the next key is tried. When every Gemini key fails/is exhausted,
    on_fallback_notice() runs BEFORE the Mana female local fallback so
    the bot warns in its status bubble first; Piper Ganji is last.
    BRIDGE_TTS_ENGINE=mana|edge|piper forces an engine (edge = Farid
    male). Raises on total failure; caller then retries once (1.2.6)
    and only then falls back to text."""
    import shutil as _sh, tempfile as _tf
    engine = os.environ.get("BRIDGE_TTS_ENGINE", "gemini")
    if engine == "gemini":
        for _conn in _gemini_connectors():
            if _gemini_exhausted(_conn):
                continue
            try:
                return _wav_to_ogg(_gemini_wav(text, _conn))
            except Exception:
                continue  # next key; 429 already marked exhausted today
        # All Gemini keys failed/exhausted: warn BEFORE backup voice.
        if on_fallback_notice is not None:
            try:
                on_fallback_notice()
            except Exception:
                pass
        engine = "mana"
    if engine == "mana":
        try:
            wav_bytes = _mana_wav(_spoken_text(text))
            if _sh.which("ffmpeg"):
                with _tf.TemporaryDirectory() as _td:
                    _wav = os.path.join(_td, "v.wav"); _ogg = os.path.join(_td, "v.ogg")
                    open(_wav, "wb").write(wav_bytes)
                    _r = subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", _wav,
                        "-codec:a", "libopus", "-b:a", "32k", _ogg],
                        capture_output=True, timeout=60)
                    if _r.returncode == 0 and os.path.isfile(_ogg):
                        return open(_ogg, "rb").read()
        except Exception:
            pass  # fall through to Piper Ganji offline fallback
    _py = None
    for _c in (os.path.join(HERE, ".venv-tts", "bin", "python"),
               os.path.join(HERE, "..", ".venv-tts", "bin", "python")):
        if os.path.isfile(_c):
            _py = _c; break
    if engine == "edge" and _py and _sh.which("ffmpeg"):
        try:
            with _tf.TemporaryDirectory() as _td:
                _mp3 = os.path.join(_td, "v.mp3"); _ogg = os.path.join(_td, "v.ogg")
                _r = subprocess.run([_py, "-m", "edge_tts", "--voice",
                    os.environ.get("BRIDGE_TTS_VOICE", "fa-IR-FaridNeural"),
                    "--rate="+os.environ.get("BRIDGE_TTS_RATE", "-5%"),
                    "--pitch="+os.environ.get("BRIDGE_TTS_PITCH", "-2Hz"),
                    "--text", text, "--write-media", _mp3],
                    capture_output=True, timeout=90)
                if _r.returncode == 0 and os.path.isfile(_mp3) and os.path.getsize(_mp3) > 0:
                    _r = subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", _mp3,
                        "-codec:a", "libopus", "-b:a", "32k", _ogg],
                        capture_output=True, timeout=60)
                    if _r.returncode == 0 and os.path.isfile(_ogg):
                        return open(_ogg, "rb").read()
        except Exception:
            pass
    import shutil, tempfile
    model = os.environ.get("BRIDGE_TTS_MODEL")
    if not model:
        for cand in (os.path.join(HERE, "state", "tts", "fa_IR-ganji-medium.onnx"),
                     os.path.join(HERE, "..", "state", "tts", "fa_IR-ganji-medium.onnx")):
            if os.path.isfile(cand):
                model = cand; break
    if not model or not os.path.isfile(model):
        raise RuntimeError("TTS model not found (BRIDGE_TTS_MODEL / state/tts)")
    piper_py = _py or sys.executable
    if not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg required for ogg/opus voice")
    with tempfile.TemporaryDirectory() as td:
        wav = os.path.join(td, "voice.wav"); ogg = os.path.join(td, "voice.ogg")
        r = subprocess.run([piper_py, "-m", "piper", "-m", model, "-f", wav],
                           input=text.encode(), capture_output=True, timeout=120)
        if r.returncode != 0 or not os.path.isfile(wav):
            raise RuntimeError("piper failed: " + r.stderr.decode()[-200:])
        r = subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", wav,
                            "-codec:a", "libopus", "-b:a", "32k", ogg],
                           capture_output=True, timeout=60)
        if r.returncode != 0:
            raise RuntimeError("ffmpeg failed: " + r.stderr.decode()[-200:])
        return open(ogg, "rb").read()


def _edit_live_status(chat_id, for_id, text):
    """Edit (or recreate) this message's live-status bubble (1.2.6).
    Never resurrects a replied id and never overwrites a newer
    message's bubble. Returns True when Telegram accepted it."""
    if _for_replied(for_id):
        _sweep_orphans(chat_id, for_id)
        return False
    try:
        info = json.load(open(STATUS_PATH))
    except Exception:
        info = None
    try:
        if info is not None:
            if str(info.get("for_message_id")) != str(for_id):
                return False
            out = call("editMessageText",
                       {"chat_id": chat_id,
                        "message_id": info["status_message_id"],
                        "text": text})
        else:
            done, through = _replied_done(REPLIED_PATH)
            if _is_done(for_id, done, through) or (
                    str(for_id).isdigit() and (through > int(for_id) or any(
                        d.isdigit() and int(d) > int(for_id) for d in done))):
                return False
            out = call("sendMessage", {"chat_id": chat_id, "text": text})
            if out.get("ok"):
                parent = os.path.dirname(os.path.abspath(STATUS_PATH))
                os.makedirs(parent, exist_ok=True)
                tmp = STATUS_PATH + ".tmp"
                with open(tmp, "w") as f:
                    json.dump(
                        {"chat_id": int(chat_id),
                         "status_message_id":
                             (out.get("result") or {}).get("message_id"),
                         "for_message_id":
                             int(for_id) if str(for_id).isdigit()
                             else for_id}, f)
                os.replace(tmp, STATUS_PATH)
        if out.get("ok"):
            if _for_replied(for_id):
                _sweep_orphans(chat_id, for_id)
                return False
            renew_typing(chat_id, for_id)
            try:
                call("sendChatAction",
                     {"chat_id": chat_id, "action": "typing"})
            except Exception:
                pass
            return True
    except Exception:
        return False
    return False

VOICE_RETRY_STATUS = "⏳ ساخت صدا شکست خورد؛ در حال ساخت مجددم…"

def synthesize_voice_with_retry(text, synth=None, on_first_failure=None):
    """1.2.6: exactly two synthesis attempts. After the first failure,
    notify (status-bubble edit) before retrying once; raise only when
    the second attempt also fails, so text fallback is never quick."""
    synth = synth or synthesize_voice
    try:
        return synth(text)
    except Exception:
        if on_first_failure is not None:
            try:
                on_first_failure()
            except Exception:
                pass  # status edit failure must not block the retry
        return synth(text)

MEDIA_METHODS={".jpg":("sendPhoto","photo"),".jpeg":("sendPhoto","photo"),".png":("sendPhoto","photo"),".webp":("sendPhoto","photo"),".mp4":("sendVideo","video"),".mov":("sendVideo","video"),".mkv":("sendVideo","video"),".mp3":("sendAudio","audio"),".m4a":("sendAudio","audio"),".wav":("sendAudio","audio"),".flac":("sendAudio","audio"),".ogg":("sendVoice","voice"),".oga":("sendVoice","voice"),".gif":("sendAnimation","animation")}
MAX_SEND=50*1024*1024
def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--mana-synth":
        sys.stdout.buffer.write(_mana_wav(sys.stdin.read()))
        return
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    kind, chat_id = sys.argv[1], sys.argv[2]
    if kind == "typing":
        targs = sys.argv[3:]
        t_for = None
        if len(targs) >= 2 and targs[0] == "--for":
            t_for, targs = targs[1], targs[2:]
        if _for_replied(t_for):
            _sweep_orphans(chat_id, t_for)
            print(json.dumps({"ok": True, "stale": True, "for": t_for}))
            return
        seconds = min(900, int(targs[0])) if targs else 900
        parent = os.path.dirname(os.path.abspath(TYPING_PATH))
        os.makedirs(parent, exist_ok=True)
        tmp = TYPING_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"chat_id": int(chat_id),
                       "message_id": int(t_for) if str(t_for).isdigit() else None,
                       "expires": int(time.time()) + seconds}, f)
        os.replace(tmp, TYPING_PATH)
        ensure_refresher()
        # One immediate pulse; refresher + listener watcher refresh
        # it every 3s
        # while TYPING_PATH exists and has not expired.
        out = call("sendChatAction", {"chat_id": chat_id, "action": "typing"})
        print(json.dumps({"ok": out.get("ok"), "typing_seconds": seconds}))
        return
    if kind == "typing-stop":
        disarm_typing()
        print(json.dumps({"ok": True}))
        return
    if kind == "status":
        if len(sys.argv) < 4:
            sys.exit(__doc__)
        sargs = sys.argv[3:]
        s_for = None
        if len(sargs) >= 2 and sargs[0] == "--for":
            s_for, sargs = sargs[1], sargs[2:]
        # Replied guard (1.2.3): a stale worker's status edit/recreate
        # after the final reply must not resurrect status or typing.
        _status_for = s_for
        if _status_for is None:
            try:
                _status_for = json.load(open(STATUS_PATH)).get("for_message_id")
            except Exception:
                _status_for = None
        if _for_replied(_status_for):
            _sweep_orphans(chat_id, _status_for)
            print(json.dumps({"ok": True, "stale": True, "for": _status_for}))
            return
        try:
            try:
                info = json.load(open(STATUS_PATH))
            except Exception:
                info = None
            if info is None:
                # No live status (a file sent first deleted it and work
                # continues): recreate a fresh status for --for, unless
                # the final reply for that id already went out or a
                # newer message was already answered (stale worker).
                if s_for is not None:
                    done, through = _replied_done(REPLIED_PATH)
                    if _is_done(s_for, done, through) or through > (int(s_for) if str(s_for).isdigit() else 0) or (
                            str(s_for).isdigit() and any(
                                d.isdigit() and int(d) > int(s_for)
                                for d in done)):
                        print(json.dumps({"ok": True, "stale": True,
                                          "for": s_for}))
                        return
                out = call("sendMessage",
                           {"chat_id": chat_id,
                            "text": " ".join(sargs)})
                if out.get("ok"):
                    parent = os.path.dirname(os.path.abspath(STATUS_PATH))
                    os.makedirs(parent, exist_ok=True)
                    tmp = STATUS_PATH + ".tmp"
                    with open(tmp, "w") as f:
                        json.dump(
                            {"chat_id": int(chat_id),
                             "status_message_id":
                                 (out.get("result") or {}).get("message_id"),
                             "for_message_id":
                                 int(s_for) if str(s_for).isdigit()
                                 else s_for}, f)
                    os.replace(tmp, STATUS_PATH)
                    renew_typing(chat_id, s_for)
                print(json.dumps({"ok": out.get("ok"),
                                  "recreated": True}))
                return
            if s_for is not None and str(
                    info.get("for_message_id")) != str(s_for):
                print(json.dumps({"ok": True, "stale": True,
                                  "for": s_for}))
                return
            out = call("editMessageText",
                       {"chat_id": chat_id,
                        "message_id": info["status_message_id"],
                        "text": " ".join(sargs)})
            if out.get("ok") and _for_replied(s_for):
                _sweep_orphans(chat_id, s_for)
                print(json.dumps({"ok": True, "stale": True, "for": s_for}))
                return
            if out.get("ok"):
                # Still working => keep "typing..." alive too. The edit
                # itself clears the chat action in the Telegram client
                # (observed 2026-12-24: editing the status made
                # "typing..." vanish until the next 3s refresh), so
                # re-pulse it immediately after the edit, not just
                # extend the flag.
                renew_typing(chat_id, s_for)
                try:
                    call("sendChatAction",
                         {"chat_id": chat_id, "action": "typing"})
                except Exception:
                    pass
            print(json.dumps({"ok": out.get("ok")}))
        except Exception as e:
            print(json.dumps({"ok": False, "error": str(e)[:120]}))
        return
    if kind == "delete":
        if len(sys.argv) < 4:
            sys.exit(__doc__)
        out = call("deleteMessage", {"chat_id": chat_id,
                                     "message_id": sys.argv[3]})
        print(json.dumps({"ok": out.get("ok")}))
        return
    if kind in ("photo","video","audio","animation","document"): kind="file"
    args = sys.argv[3:]
    for_id = None
    if len(args) >= 2 and args[0] == "--for":
        for_id, args = args[1], args[2:]
    if not args:
        sys.exit(__doc__)
    # Exactly-once guard: serialize sends, refuse a second final reply for
    # the same incoming message_id (duplicate wakes / parallel workers).
    lock_f = open(REPLIED_PATH + ".lock", "a+")
    fcntl.flock(lock_f, fcntl.LOCK_EX)
    if for_id is None:
        # Refuse rather than infer: inference from STATUS_PATH
        # misattributes a stale duplicate worker's late send to whatever
        # newer message is live by then. The caller has the incoming
        # message_id in its payload; make it say so explicitly.
        print(json.dumps({
            "ok": False,
            "error": "missing --for: retry with --for <incoming "
                     "message_id> (max id for a batch, <id>-file for an "
                     "attachment, unique token for proactive messages). "
                     "Nothing was sent."}))
        sys.exit(2)
    done, through = _replied_done(REPLIED_PATH)
    if _is_done(for_id, done, through):
        _sweep_orphans(chat_id, for_id)
        print(json.dumps({"ok": True, "duplicate": True, "for": for_id}))
        return
    _attempts=_read_attempts(REPLIED_PATH, for_id)
    if _attempts and _attempts[-1].get("state") in ("sending","ambiguous","failed-terminal"):
        _sweep_orphans(chat_id, for_id)
        print(json.dumps({"ok": True, "duplicate": True, "locked_final": True, "for": for_id}))
        return
    if sum(1 for r in _attempts if r.get("state")=="failed") >= 3:
        _record_attempt(REPLIED_PATH, for_id, "failed-terminal")
        print(json.dumps({"ok": False, "locked_final": True, "for": for_id}))
        return
        return
    if kind == "file" and not " ".join(args[1:]).strip():
        # Caption rule enforced in code: file+caption is the one answer
        # bubble; a captionless file forces a second text bubble.
        # Refuse before touching typing/status; nothing is sent.
        print(json.dumps({
            "ok": False,
            "error": "file requires a caption: file <chat_id> "
                     "--for <id>-file <path> <caption...> — the "
                     "file+caption is the one answer bubble. "
                     "Nothing was sent."}))
        sys.exit(2)
    # A real reply is going out: typing stops now; live status is deleted
    # after a successful send (below), only if it belongs to this reply.
    if kind == "file" and os.path.getsize(args[0]) > MAX_SEND:
        print(json.dumps({"ok":False,"error":"file over 50MB; nothing sent"})); sys.exit(2)
    voice_path = None
    _auto_voice = (kind == "text" and _reply_wants_voice(for_id))
    if _auto_voice:
        kind = "voice"
    if kind == "voice":
        try:
            import tempfile
            fd, voice_path = tempfile.mkstemp(suffix=".ogg"); os.close(fd)
            open(voice_path, "wb").write(synthesize_voice_with_retry(
                " ".join(args),
                synth=lambda _t: synthesize_voice(
                    _t, on_fallback_notice=lambda: _edit_live_status(
                        chat_id, for_id, VOICE_FALLBACK_STATUS)),
                on_first_failure=lambda: _edit_live_status(
                    chat_id, for_id, VOICE_RETRY_STATUS)))
        except Exception:
            # Second synthesis failure only: text fallback, same --for,
            # exactly once; keep the full text as one bubble.
            kind = "text"
            args = [" ".join(args)]
    _record_attempt(REPLIED_PATH, for_id, "sending")
    try:
        _tinfo = json.load(open(TYPING_PATH))
        _tmid = _tinfo.get("message_id")
        _fbase = str(for_id).removesuffix("-file")
        if _tmid is None or str(_tmid) == _fbase or (
                str(_tmid).isdigit() and _fbase.isdigit()
                and int(_tmid) <= int(_fbase)):
            disarm_typing()
    except Exception:
        pass
    try:
      if kind == "text":
        out = call("sendMessage", {"chat_id": chat_id, "text": args[0], "reply_markup": json.dumps({"keyboard":[[{"text":"🏓 پینگ"},{"text":"📊 وضعیت"}],[{"text":"🪙 مصرف توکن ها"},{"text":"🛑 لغو"}]],"resize_keyboard":True,"is_persistent":True}, ensure_ascii=False)})
      elif kind == "file":
        path = args[0]
        caption = " ".join(args[1:])
        ext = os.path.splitext(path)[1].lower()
        method, field = MEDIA_METHODS.get(ext, ("sendDocument", "document"))
        out = call(method, {"chat_id": chat_id, "caption": caption}, {field: path})
      elif kind == "voice":
        out = call("sendVoice", {"chat_id": chat_id}, {"voice": voice_path})
      else:
        sys.exit("kind must be text, file, voice, typing, typing-stop, status or delete")
    except SystemExit:
        raise
    except Exception as e:
        _record_attempt(REPLIED_PATH, for_id, "ambiguous")
        _sweep_orphans(chat_id, for_id)
        print(json.dumps({"ok": False, "ambiguous": True, "locked_final": True, "for": for_id, "error": str(e)[:120]}))
        return
    if out.get("ok"):
        with open(REPLIED_PATH, "a") as f:
            f.write(json.dumps(
                {"for": for_id, "ts": int(time.time()),
                 "sent_message_id": (out.get("result") or {}).get("message_id")}
            ) + "\n")
            f.flush()
            os.fsync(f.fileno())
        _record_attempt(REPLIED_PATH, for_id, "sent")
        clear_status(chat_id, for_id)
    if not out.get("ok"):
        _fails=sum(1 for r in _read_attempts(REPLIED_PATH, for_id) if r.get("state")=="failed")+1
        _record_attempt(REPLIED_PATH, for_id, "failed-terminal" if _fails>=3 else "failed")
        if _fails>=3:
            _sweep_orphans(chat_id, for_id)
    print(json.dumps({"ok": out.get("ok"),
                      "message_id": (out.get("result") or {}).get("message_id")}))


if __name__ == "__main__":
    main()
