#!/usr/bin/env python3
"""Deploy the bridge Worker + D1 via the Cloudflare API (no wrangler needed).

Required environment:
  CF_API_TOKEN     Cloudflare API token (Workers Scripts Edit + D1 Edit)
  CF_ACCOUNT_ID    your Cloudflare account id
  ALLOWED_USER_ID  your numeric Telegram user id
  WAKE_EMAIL       your Muse Mail address, e.g. you@muse.ai
  FROM_EMAIL       Gmail address that sends the wake email
Optional:
  WORKER_NAME      default: muse-telegram-bridge
  D1_DATABASE_ID   reuse an existing D1 instead of creating one

WARNING (learned the hard way): uploading a Worker through this API
replaces its bindings. Dashboard secrets/vars that are not part of the
upload are WIPED. Set the four secrets in the dashboard AFTER deploying,
and if you redeploy later, expect to set them again. That is why this
script refuses to run without --force.
"""
import json
import os
import sys
import urllib.request
import uuid

API = "https://api.cloudflare.com/client/v4"
TOKEN = os.environ.get("CF_API_TOKEN", "")
ACCOUNT = os.environ.get("CF_ACCOUNT_ID", "")
WORKER = os.environ.get("WORKER_NAME", "muse-telegram-bridge")


def req(method, path, data=None, ctype="application/json"):
    r = urllib.request.Request(API + path, data=data, method=method,
                               headers={"Authorization": f"Bearer {TOKEN}",
                                        "Content-Type": ctype})
    try:
        with urllib.request.urlopen(r, timeout=60) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def main():
    if "--force" not in sys.argv:
        print(__doc__)
        print("Refusing without --force (redeploy wipes dashboard secrets).")
        sys.exit(3)
    for k in ("CF_API_TOKEN", "CF_ACCOUNT_ID", "ALLOWED_USER_ID",
              "WAKE_EMAIL", "FROM_EMAIL"):
        if not os.environ.get(k):
            sys.exit(f"missing env {k}")

    db_id = os.environ.get("D1_DATABASE_ID", "")
    if not db_id:
        out = req("POST", f"/accounts/{ACCOUNT}/d1/database",
                  json.dumps({"name": "muse-telegram-queue"}).encode())
        if not out.get("success"):
            # maybe it already exists; list and find it
            lst = req("GET", f"/accounts/{ACCOUNT}/d1/database")
            for db in lst.get("result") or []:
                if db.get("name") == "muse-telegram-queue":
                    db_id = db["uuid"]
                    break
            if not db_id:
                sys.exit(f"D1 create failed: {out.get('errors')}")
        else:
            db_id = out["result"]["uuid"]
    print("D1:", db_id)

    code = open(os.path.join(os.path.dirname(__file__), "..", "worker.js"),
                "rb").read()
    metadata = {
        "main_module": "worker.js",
        "compatibility_date": "2025-01-01",
        "bindings": [
            {"type": "d1", "name": "DB", "id": db_id},
            {"type": "plain_text", "name": "ALLOWED_USER_ID",
             "text": os.environ["ALLOWED_USER_ID"]},
            {"type": "plain_text", "name": "WAKE_EMAIL",
             "text": os.environ["WAKE_EMAIL"]},
            {"type": "plain_text", "name": "FROM_EMAIL",
             "text": os.environ["FROM_EMAIL"]},
        ],
    }
    boundary = uuid.uuid4().hex
    body = (f"--{boundary}\r\nContent-Disposition: form-data; "
            f'name="metadata"\r\nContent-Type: application/json\r\n\r\n'
            + json.dumps(metadata) + "\r\n").encode()
    body += (f"--{boundary}\r\nContent-Disposition: form-data; "
             f'name="worker.js"; filename="worker.js"\r\n'
             f"Content-Type: application/javascript+module\r\n\r\n").encode()
    body += code + f"\r\n--{boundary}--\r\n".encode()
    out = req("PUT", f"/accounts/{ACCOUNT}/workers/scripts/{WORKER}", body,
              f"multipart/form-data; boundary={boundary}")
    print("deploy:", out.get("success"), out.get("errors") or "")
    if not out.get("success"):
        sys.exit(1)
    sub = req("POST",
              f"/accounts/{ACCOUNT}/workers/scripts/{WORKER}/subdomain",
              json.dumps({"enabled": True}).encode())
    print("workers.dev subdomain:", sub.get("success"))
    print("\nNext: set the 4 secrets in the Cloudflare dashboard "
          "(Workers -> muse-telegram-bridge -> Settings -> "
          "Variables and Secrets, type = Secret):")
    print("  BOT_TOKEN, GMAIL_APP_PASSWORD, WEBHOOK_SECRET, QUEUE_SECRET")
    print("Then POST /setup with Authorization: Bearer <QUEUE_SECRET> "
          "to register the Telegram webhook.")


if __name__ == "__main__":
    main()
