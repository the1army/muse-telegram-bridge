#!/usr/bin/env python3
"""Send a Telegram message/file as the bridge bot.

Usage:
  BOT_TOKEN=... python3 scripts/send-telegram.py text <chat_id> <text>
  BOT_TOKEN=... python3 scripts/send-telegram.py file <chat_id> <path> [caption]

Keep BOT_TOKEN in a secret store (e.g. Muse Secure Vault), never in code
or chat. This script reads it from the environment only.

Typing: `typing <chat_id> [seconds]` arms TYPING_PATH (default
./telegram-typing.json, shared with listener.py) so the listener refreshes
the typing indicator every 4s until the reply is sent or the expiry
(default 180s) passes; `typing-stop <chat_id>` disarms it. Sending text or
a file deletes TYPING_PATH first, so typing stops the moment the reply
goes out. Only arm typing while actively working on the user's message,
never when idle; after a progress message, re-arm it if still working.

Live status: listener.py/worker send an editable status message inside the
chat and record it in STATUS_PATH (default ./telegram-status.json, shared).
`status <chat_id> <text>` edits it to say exactly what is happening now;
sending text/file deletes it first so no stale status remains. `delete
<chat_id> <message_id>` deletes a status message by id (sleep path, where
the id comes from the queue row's status_message_id).
"""
import json
import mimetypes
import os
import sys
import time
import urllib.request
import uuid

TOKEN = os.environ.get("BOT_TOKEN", "")
TYPING_PATH = os.environ.get("TYPING_PATH", "./telegram-typing.json")
STATUS_PATH = os.environ.get("STATUS_PATH", "./telegram-status.json")
if not TOKEN:
    sys.exit("BOT_TOKEN env var is required")


def call(method, payload=None, files=None):
    url = f"https://api.telegram.org/bot{TOKEN}/{method}"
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
        return json.loads(r.read())


def disarm_typing():
    try:
        os.unlink(TYPING_PATH)
    except OSError:
        pass


def clear_status(chat_id):
    """Delete the live-status message recorded in STATUS_PATH, if any."""
    try:
        info = json.load(open(STATUS_PATH))
        call("deleteMessage", {"chat_id": chat_id,
                               "message_id": info["status_message_id"]})
    except Exception:
        pass
    try:
        os.unlink(STATUS_PATH)
    except OSError:
        pass


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    kind, chat_id = sys.argv[1], sys.argv[2]
    if kind == "typing":
        seconds = int(sys.argv[3]) if len(sys.argv) > 3 else 180
        parent = os.path.dirname(os.path.abspath(TYPING_PATH))
        os.makedirs(parent, exist_ok=True)
        tmp = TYPING_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"chat_id": int(chat_id), "message_id": None,
                       "expires": int(time.time()) + seconds}, f)
        os.replace(tmp, TYPING_PATH)
        # One immediate pulse; the listener watcher refreshes it every 4s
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
        try:
            info = json.load(open(STATUS_PATH))
            out = call("editMessageText",
                       {"chat_id": chat_id,
                        "message_id": info["status_message_id"],
                        "text": sys.argv[3]})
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
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    # A real reply is going out: typing + live status stop now.
    disarm_typing()
    clear_status(chat_id)
    if kind == "text":
        out = call("sendMessage", {"chat_id": chat_id, "text": sys.argv[3]})
    elif kind == "file":
        path = sys.argv[3]
        caption = sys.argv[4] if len(sys.argv) > 4 else ""
        ext = os.path.splitext(path)[1].lower()
        if ext in (".jpg", ".jpeg", ".png", ".webp"):
            out = call("sendPhoto", {"chat_id": chat_id, "caption": caption},
                       {"photo": path})
        else:
            out = call("sendDocument", {"chat_id": chat_id, "caption": caption},
                       {"document": path})
    else:
        sys.exit("kind must be text, file, typing, typing-stop, status or delete")
    print(json.dumps({"ok": out.get("ok"),
                      "message_id": (out.get("result") or {}).get("message_id")}))


if __name__ == "__main__":
    main()
