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
  BOT_TOKEN       bot token (from a secret store, never hardcode)
  ALLOWED_USER_ID numeric Telegram user id (only this chat is typed in)
  TYPING_PATH     default ./telegram-typing.json (shared with
                  listener.py / send-telegram.py)
"""
import fcntl
import json
import os
import sys
import time
import urllib.parse
import urllib.request

TOKEN = os.environ.get("BOT_TOKEN", "")
ALLOWED = int(os.environ.get("ALLOWED_USER_ID", "0") or 0)
TYPING_PATH = os.environ.get("TYPING_PATH", "./telegram-typing.json")
if not TOKEN:
    sys.exit("BOT_TOKEN env var is required")


def send_typing(chat_id):
    data = urllib.parse.urlencode(
        {"chat_id": chat_id, "action": "typing"}).encode()
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{TOKEN}/sendChatAction", data=data)
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read())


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
        except Exception:
            log("typing file gone (reply sent); refresher exits")
            return 0  # disarmed (reply sent) or never armed: stop typing
        if time.time() >= float(info.get("expires") or 0):
            try:
                os.unlink(TYPING_PATH)
            except OSError:
                pass
            log("typing expired; refresher exits")
            return 0
        chat_id = info.get("chat_id")
        if ALLOWED and str(chat_id) != str(ALLOWED):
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
