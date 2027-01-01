#!/usr/bin/env python3
"""Standalone Telegram typing-indicator refresher.

This standalone refresher is one half of typing renewal; the listener's
typing_watcher thread is the other (it refreshes typing itself, resumes
it after a listener restart, and resurrects this process if it died).
Either alone can die with reaped detached processes, leaving the
"typing..." indicator dead a few seconds into a reply. This process
owns exactly one job:

  while TYPING_PATH exists and has not expired, call sendChatAction
  ("typing") every 3s (Telegram shows it ~5s; 4s leaves too thin a
  margin once request latency counts); exit as soon as the file
  disappears (send-telegram.py deletes it when the final reply goes
  out) or expires. Start/exit/errors are logged — a silent refresher
  makes a dead indicator undiagnosable from logs.

Single instance via flock on TYPING_PATH + ".lock": whoever arms typing
(listener.py on a new message, send-telegram.py `typing` while working)
spawns this script detached; a second spawn sees the lock held and exits
at once, so there is never more than one refresher and no conflict with
the listener (this script never calls getUpdates). Only ever types in the allowlisted
user's chat.

Named typing_refresher.py, never typing.py: a typing.py beside the other
scripts shadows the stdlib `typing` module (the script directory is
sys.path[0]) and breaks imports — verified live 2026-12-24.

Environment:
  TELEGRAM_CRED   Secure Vault connection id (default custom.telegram-bridge)
  ALLOWED_USER_ID numeric Telegram user id (only this chat is typed in)
  TYPING_PATH     default ./telegram-typing.json (shared with
                  listener.py / send-telegram.py)
  REPLIED_PATH    default ./telegram-replied.jsonl (a replied id is
                  never typed for again)
"""
import fcntl
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request


# --- 1.9.25: self-load config.env before any env read ---
# Root cause of the 2027-01-01 outage: send-telegram.py self-loaded
# config.env since 1.9.14, but listener.py/typing_refresher.py still
# depended on whoever spawned them having sourced it. A watchdog spawn
# with a bare environment died instantly ("ALLOWED_USER_ID env var is
# required", 84 times in the live log), heartbeat went stale, the
# webhook armed, and the owner's message sat in the cloud queue with
# typing/status held. Every long-lived piece now loads the install's
# own config.env itself (beside the file, one level up for the repo
# scripts/ layout, or $BRIDGE_DIR/config.env). Real environment values
# always win; nothing is printed; a missing config still fails closed
# on the allowlist check below, never open.
def _load_bridge_config():
    here = os.path.dirname(os.path.abspath(__file__))
    cands = []
    bd = os.environ.get("BRIDGE_DIR", "").strip()
    if bd:
        cands.append(os.path.join(os.path.expanduser(bd), "config.env"))
    cands += [os.path.join(here, "config.env"),
              os.path.join(here, "..", "config.env")]
    seen = set()
    for cand in cands:
        cand = os.path.normpath(cand)
        if cand in seen or not os.path.isfile(cand):
            continue
        seen.add(cand)
        try:
            lines = open(cand, encoding="utf-8", errors="replace").readlines()
        except Exception:
            continue
        for line in lines:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("export "):
                line = line[7:].strip()
            if "=" not in line:
                continue
            key, _, val = line.partition("=")
            key = key.strip()
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
                continue
            if key in os.environ:
                continue
            val = val.strip()
            if len(val) >= 2 and val[0] == val[-1] and val[0] in "\"'":
                val = val[1:-1]
            def _exp(m):
                name = m.group(1) or m.group(2)
                return os.environ.get(name, m.group(0))
            val = re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)",
                         _exp, val)
            os.environ[key] = os.path.expanduser(val)
        break

try:
    _load_bridge_config()
except Exception:
    pass

# Token never appears here: it lives in Muse Secure Vault as a custom API
# connection (host api.telegram.org, path template /bot{}) and the egress
# proxy swaps the surrogate segment for the real token. TELEGRAM_CRED is
# the connection id the owner created, e.g. custom.telegram-bridge.
# Never put the raw bot token in env, files, chat or logs.
import sys as _sys
_sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
try:
    from dynamic_credentials import (dynamic_credential_entry,
                                     ensure_allowed_url, read_json_response)
except Exception:  # outside Muse: import must still work (1.9.19)
    def dynamic_credential_entry(name):
        raise RuntimeError(
            "dynamic_credentials helper is unavailable in this "
            "environment; run inside Muse with the Secure Vault "
            "connection configured")
    def ensure_allowed_url(url, hosts):
        from urllib.parse import urlparse
        if urlparse(url).hostname not in hosts:
            raise RuntimeError("URL host is not allowlisted")
        return url
    def read_json_response(resp):
        return json.loads(resp.read().decode("utf-8", "replace"))

TELEGRAM_CRED = os.environ.get("TELEGRAM_CRED", "custom.telegram-bridge")
TELEGRAM_HOST = "api.telegram.org"


def api_url(method):
    surrogate = str(dynamic_credential_entry(TELEGRAM_CRED)["surrogate"]).strip()
    url = f"https://{TELEGRAM_HOST}/bot{surrogate}/{method}"
    ensure_allowed_url(url, [TELEGRAM_HOST])
    return url


ALLOWED = int(os.environ.get("ALLOWED_USER_ID", "0") or 0)
TYPING_PATH = os.environ.get("TYPING_PATH", "./telegram-typing.json")
REPLIED_PATH = os.environ.get("REPLIED_PATH", "./telegram-replied.jsonl")


def message_replied(message_id):
    """True when a final reply/cancel for this id is recorded (1.2.3):
    typing for a replied id must never be refreshed again."""
    if message_id is None:
        return False
    base = str(message_id).removesuffix("-file")
    if not base.isdigit():
        return False
    try:
        for line in open(REPLIED_PATH):
            if not line.strip():
                continue
            try: rec = json.loads(line)
            except Exception: continue
            if not isinstance(rec,dict): continue
            key = str(rec.get("for"))
            if key == "__compacted_through__":
                if int(base) <= int(rec.get("through") or 0):
                    return True
            elif key == base:
                return True  # exact final only; lone -file is not final
    except Exception:
        pass
    return False


def send_typing(chat_id):
    data = urllib.parse.urlencode(
        {"chat_id": chat_id, "action": "typing"}).encode()
    req = urllib.request.Request(
        api_url("sendChatAction"), data=data)
    with urllib.request.urlopen(req, timeout=15) as resp:
        return read_json_response(resp)


def log(msg):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


def main():
    parent = os.path.dirname(os.path.abspath(TYPING_PATH))
    os.makedirs(parent, exist_ok=True)
    lock = open(TYPING_PATH + ".lock", "a+")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return 0  # another refresher already owns typing; no conflict
    log("typing refresher up")
    last_sent = 0.0
    last_key = None
    last_err_log = 0.0
    while True:
        try:
            info = json.load(open(TYPING_PATH))
            if not isinstance(info, dict):
                time.sleep(1); continue
            try:
                float(info.get("expires") or 0)
            except Exception:
                time.sleep(1); continue
        except Exception:
            log("typing file gone (reply sent); refresher exits")
            return 0  # disarmed (reply sent) or never armed: stop typing
        if message_replied(info.get("message_id")):
            try:
                os.unlink(TYPING_PATH)
            except OSError:
                pass
            log("typing message already replied; refresher exits")
            return 0
        if time.time() >= float(info.get("expires") or 0):
            try:
                os.unlink(TYPING_PATH)
            except OSError:
                pass
            log("typing expired; refresher exits")
            return 0
        chat_id = info.get("chat_id")
        if not ALLOWED or str(chat_id) != str(ALLOWED):
            log("typing chat is not the owner; refresher exits")
            return 0  # never type anywhere but the owner's chat
        key = (str(chat_id), str(info.get("message_id")))
        now = time.time()
        if key != last_key or now - last_sent >= 3:
            try:
                send_typing(chat_id)
                last_sent = now
                last_key = key
            except Exception as e:
                last_sent = now - 2  # retry in ~1s, never spin
                if now - last_err_log >= 30:
                    last_err_log = now
                    log(f"sendChatAction failed: {type(e).__name__}: "
                        f"{str(e)[:120]}")
        time.sleep(1)


if __name__ == "__main__":
    sys.exit(main())
