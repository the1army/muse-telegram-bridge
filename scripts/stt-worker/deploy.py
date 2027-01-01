#!/usr/bin/env python3
"""Deploy muse-stt worker (Workers AI binding + STT_SECRET) on the owner's
owner account. Secret value lives only in secret.local.json
(mode 600) and the Worker secret_text binding."""
import json, os, sys, urllib.request, urllib.error
sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
from dynamic_credentials import add_surrogate_to_request, read_json_response

ACCOUNT = os.environ["CF_ACCOUNT_ID"]  # owner Cloudflare account id
SCRIPT = os.environ.get("STT_WORKER_NAME", "muse-stt")
BASE = "https://api.cloudflare.com/client/v4"
HERE = os.path.dirname(os.path.abspath(__file__))


def req(method, path, data=None, headers=None):
    r = urllib.request.Request(BASE + path, data=data, method=method)
    for k, v in (headers or {}).items():
        r.add_header(k, v)
    add_surrogate_to_request(r, "custom.cloudflare",
                             allowed_hosts=("api.cloudflare.com",))
    try:
        return read_json_response(urllib.request.urlopen(r, timeout=60))
    except urllib.error.HTTPError as e:
        print(f"HTTP {e.code}: {e.read().decode('utf-8','replace')[:800]}",
              file=sys.stderr)
        sys.exit(2)


def main():
    secret = json.load(open(os.path.join(HERE, "secret.local.json")))["STT_SECRET"]
    code = open(os.path.join(HERE, "worker.js"), "rb").read()
    boundary = "----musestt1234"
    meta = {"main_module": "worker.js",
            "compatibility_date": "2026-01-01",
            "bindings": [
                {"type": "ai", "name": "AI"},
                {"type": "secret_text", "name": "STT_SECRET", "text": secret},
            ]}
    body = (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"metadata\"\r\n\r\n{json.dumps(meta)}\r\n"
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"worker.js\"; filename=\"worker.js\"\r\n"
        "Content-Type: application/javascript+module\r\n\r\n"
    ).encode() + code + f"\r\n--{boundary}--\r\n".encode()
    out = req("PUT", f"/accounts/{ACCOUNT}/workers/scripts/{SCRIPT}", data=body,
              headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
    print("deploy:", out.get("success"), out.get("errors"))
    if not out.get("success"):
        raise SystemExit(f"STT DEPLOY FAILED: {out.get('errors')}")
    out = req("POST", f"/accounts/{ACCOUNT}/workers/scripts/{SCRIPT}/subdomain",
              data=json.dumps({"enabled": True}).encode(),
              headers={"Content-Type": "application/json"})
    print("subdomain:", out.get("success"), out.get("errors"))
    if not out.get("success"):
        raise SystemExit(f"STT DEPLOY FAILED subdomain: {out.get('errors')}")
    print(f"url: https://{SCRIPT}.<your-subdomain>.workers.dev")


if __name__ == "__main__":
    main()
