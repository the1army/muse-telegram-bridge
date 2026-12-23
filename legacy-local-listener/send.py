#!/usr/bin/env python3
"""Send a reply/file to the paired owner via the Muse Telegram bot.

Usage:
  send.py text <chat_id> <text...>
  send.py file <chat_id> <path> [caption...]
Token stays in Secure Vault (custom.telegram-bridge); surrogate URL only.
Only ever sends to the allowlisted chat recorded in state, unless the
chat_id argument matches it exactly.
"""
import json
import mimetypes
import os
import sys
import urllib.parse
import urllib.request
import uuid

sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
from dynamic_credentials import dynamic_credential_entry, ensure_allowed_url, read_json_response

HERE = os.path.dirname(os.path.abspath(__file__))
CRED = "custom.telegram-bridge"
HOST = "api.telegram.org"


def api_url(method):
    surrogate = str(dynamic_credential_entry(CRED)["surrogate"]).strip()
    url = f"https://{HOST}/bot{surrogate}/{method}"
    ensure_allowed_url(url, [HOST])
    return url


def main():
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    kind, chat_id = sys.argv[1], sys.argv[2]
    st = json.load(open(os.path.join(HERE, "state", "state.json")))
    if str(st.get("allowed_user_id")) != str(chat_id) and not st.get("allow_chat_id"):
        # Private chats: chat_id == user_id. Refuse any other destination.
        if str(chat_id) != str(st.get("allowed_user_id")):
            sys.exit("refusing: chat_id is not the allowlisted owner")
    if kind == "text":
        data = urllib.parse.urlencode(
            {"chat_id": chat_id, "text": " ".join(sys.argv[3:])}).encode()
        req = urllib.request.Request(api_url("sendMessage"), data=data)
    elif kind == "file":
        path = sys.argv[3]
        caption = " ".join(sys.argv[4:])
        boundary = uuid.uuid4().hex
        fname = os.path.basename(path)
        ctype = mimetypes.guess_type(fname)[0] or "application/octet-stream"
        body = b""
        for name, value in (("chat_id", chat_id), ("caption", caption)):
            body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                     f'name="{name}"\r\n\r\n{value}\r\n').encode()
        body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                 f'name="document"; filename="{fname}"\r\n'
                 f"Content-Type: {ctype}\r\n\r\n").encode()
        body += open(path, "rb").read() + f"\r\n--{boundary}--\r\n".encode()
        req = urllib.request.Request(
            api_url("sendDocument"), data=body,
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
    else:
        sys.exit(__doc__)
    with urllib.request.urlopen(req, timeout=120) as resp:
        out = read_json_response(resp)
    print(json.dumps({"ok": out.get("ok"),
                      "message_id": (out.get("result") or {}).get("message_id")}))
    return 0 if out.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
