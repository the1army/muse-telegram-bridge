#!/usr/bin/env python3
"""Send a Telegram message/file as the bridge bot.

Usage:
  BOT_TOKEN=... python3 scripts/send-telegram.py text <chat_id> <text>
  BOT_TOKEN=... python3 scripts/send-telegram.py file <chat_id> <path> [caption]

Keep BOT_TOKEN in a secret store (e.g. Muse Secure Vault), never in code
or chat. This script reads it from the environment only.
"""
import json
import mimetypes
import os
import sys
import urllib.request
import uuid

TOKEN = os.environ.get("BOT_TOKEN", "")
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


def main():
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    kind, chat_id = sys.argv[1], sys.argv[2]
    if kind == "typing":
        # One typing pulse (~5s in Telegram). To keep it visible until the
        # reply lands, repeat every 4s while actively working and stop the
        # moment the reply is sent; never pulse when idle.
        out = call("sendChatAction", {"chat_id": chat_id, "action": "typing"})
    elif kind == "text":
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
        sys.exit("kind must be text or file")
    print(json.dumps({"ok": out.get("ok"),
                      "message_id": (out.get("result") or {}).get("message_id")}))


if __name__ == "__main__":
    main()
