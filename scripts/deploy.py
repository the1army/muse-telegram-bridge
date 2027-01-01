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
  WORKER_URL       public bridge URL, e.g.
                   https://muse-telegram-bridge.<subdomain>.workers.dev
                   (needed by the sleep-watchdog cron to re-arm the
                   webhook after Muse sleeps; set it on redeploy once
                   the workers.dev subdomain is known)
  D1_DATABASE_ID   reuse an existing D1 instead of creating one

Redeploy safety: uploading a Worker drops dashboard variables that are
not part of the upload, unless the metadata carries keep_bindings. This
script always sends keep_bindings ["secret_text", "plain_text"],
re-sends every plain var, and verifies the resulting bindings, so
redeploying keeps the four dashboard secrets and the plain vars.
Secrets must be type Secret in the dashboard (Text values are visible
there); the preflight below refuses to deploy while any of the four
secret names exists as plain text.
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


SECRET_NAMES = ("BOT_TOKEN", "GMAIL_APP_PASSWORD",
                "WEBHOOK_SECRET", "QUEUE_SECRET")


def current_bindings():
    out = req("GET", f"/accounts/{ACCOUNT}/workers/scripts/{WORKER}/settings")
    if out.get("success"):
        return (out.get("result") or {}).get("bindings") or []
    errors = out.get("errors") or []
    # Only a genuine "script not found" means first install; any other
    # failure (auth, API) must abort, never bypass the secret guard.
    if any(e.get("code") in (10007, 10090) for e in errors):
        return []
    sys.exit(f"DEPLOY FAILED: cannot read current bindings: {errors}")


def build_metadata(db_id, has_watchdog=False):
    meta = {
        "main_module": "worker.js",
        "compatibility_date": "2025-01-01",
        # The load-bearing line: without "plain_text" here, a redeploy
        # wipes dashboard variables; without "secret_text", secrets are
        # at risk. Keep both, always.
        "keep_bindings": ["secret_text", "plain_text"],
        "bindings": [
            {"type": "d1", "name": "DB", "id": db_id},
            {"type": "durable_object_namespace", "name": "WATCHDOG",
             "class_name": "WatchdogAlarm"},
            {"type": "plain_text", "name": "ALLOWED_USER_ID",
             "text": os.environ["ALLOWED_USER_ID"]},
            {"type": "plain_text", "name": "WAKE_EMAIL",
             "text": os.environ["WAKE_EMAIL"]},
            {"type": "plain_text", "name": "FROM_EMAIL",
             "text": os.environ["FROM_EMAIL"]},
        ] + ([{"type": "plain_text", "name": "WORKER_URL",
               "text": os.environ["WORKER_URL"]}]
             if os.environ.get("WORKER_URL") else []),
    }
    if not has_watchdog:
        # 1.9.4 exact sleep watchdog alarm; migration only on first
        # deploy that introduces the class (redeploys omit it).
        meta["migrations"] = {"new_tag": "v1", "steps": [
            {"new_sqlite_classes": ["WatchdogAlarm"]}]}
    return meta


def main():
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

    # Preflight: never deploy over secret values stored as plain text.
    before = {b.get("name"): b.get("type") for b in current_bindings()}
    plain_secrets = [n for n in SECRET_NAMES if before.get(n) == "plain_text"]
    if plain_secrets:
        sys.exit("Refusing to deploy: " + ", ".join(plain_secrets) +
                 " exist(s) as plain Text variables (visible in the "
                 "dashboard). Convert them to type Secret first, then "
                 "redeploy; keep_bindings will preserve them.")
    code = open(os.path.join(os.path.dirname(__file__), "..", "worker.js"),
                "rb").read()
    metadata = build_metadata(db_id, before.get('WATCHDOG') == 'durable_object_namespace')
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
    if not sub.get("success"):
        sys.exit(f"DEPLOY FAILED subdomain: {sub.get('errors')}")
    # Sleep-watchdog cron (every minute): while Muse is awake she polls
    # Telegram directly with the webhook OFF and sends heartbeats; if the
    # heartbeat stops, the Worker re-arms the webhook so the next message
    # queues on Cloudflare and the wake email fires.
    sch = req("PUT",
              f"/accounts/{ACCOUNT}/workers/scripts/{WORKER}/schedules",
              json.dumps([{"cron": "* * * * *"}]).encode())
    print("cron schedules:", sch.get("success"), sch.get("errors") or "")
    if not sch.get("success"):
        sys.exit(f"DEPLOY FAILED cron: {sch.get('errors')}")
    # Post-deploy verification: every secret that existed before must
    # still exist as secret_text, and the plain vars must be present.
    after = {b.get("name"): b.get("type") for b in current_bindings()}
    lost = [n for n in SECRET_NAMES
            if before.get(n) == "secret_text" and after.get(n) != "secret_text"]
    missing_plain = [n for n in ("ALLOWED_USER_ID", "WAKE_EMAIL", "FROM_EMAIL")
                     if after.get(n) != "plain_text"]
    print("bindings after deploy:",
          sorted((t, n) for n, t in after.items()))
    if lost or missing_plain:
        sys.exit(f"DEPLOY VERIFICATION FAILED lost_secrets={lost} "
                 f"missing_plain={missing_plain}")
    print("redeploy check: secrets and plain vars preserved")
    print("\nNext: set the 4 secrets in the Cloudflare dashboard "
          "(Workers -> muse-telegram-bridge -> Settings -> "
          "Variables and Secrets, type = Secret):")
    print("  BOT_TOKEN, GMAIL_APP_PASSWORD, WEBHOOK_SECRET, QUEUE_SECRET")
    print("Then POST /setup with Authorization: Bearer <QUEUE_SECRET> "
          "to register the Telegram webhook.")


if __name__ == "__main__":
    main()
