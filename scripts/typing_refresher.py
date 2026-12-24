#!/usr/bin/env python3
"""Standalone Telegram typing-indicator refresher.

Typing renewal is deliberately NOT part of listener.py: if the listener
dies or restarts mid-reply, the "typing..." indicator on top of the chat
must keep refreshing until the reply lands. This tiny process owns
exactly one job:

  while TYPING_PATH exists and has not expired, call sendChatAction
  ("typing") every 4s; exit as soon as the file disappears
  (send-telegram.py deletes it when the final reply goes out) or expires.

Single instance via flock on TYPING_PATH + ".lock": whoever arms typing
(listener.py on a new message, send-telegram.py `typing` while working)
spawns this script detached; a second spawn sees the lock held and exits
at once, so there is never more than one refresher and no conflict with
the listener (the listener no longer calls sendChatAction at all, and
this script never calls getUpdates). Only ever types in the allowlisted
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


def main():
    parent = os.path.dirname(os.path.abspath(TYPING_PATH))
    os.makedirs(parent, exist_ok=True)
    lock = open(TYPING_PATH + ".lock", "a+")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return 0  # another refresher already owns typing; no conflict
    last_sent = 0.0
    last_key = None
    while True:
        try:
            info = json.load(open(TYPING_PATH))
        except Exception:
            return 0  # disarmed (reply sent) or never armed: stop typing
        if time.time() >= float(info.get("expires") or 0):
            try:
                os.unlink(TYPING_PATH)
            except OSError:
                pass
            return 0
        chat_id = info.get("chat_id")
        if ALLOWED and str(chat_id) != str(ALLOWED):
            return 0  # never type anywhere but the owner's chat
        key = (str(chat_id), str(info.get("message_id")))
        now = time.time()
        if key != last_key or now - last_sent >= 4:
            try:
                send_typing(chat_id)
                last_sent = now
                last_key = key
            except Exception:
                last_sent = now - 2  # retry in ~2s, never spin
        time.sleep(1)


if __name__ == "__main__":
    sys.exit(main())
