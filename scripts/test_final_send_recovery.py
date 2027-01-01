#!/usr/bin/env python3
"""Dry tests for final-send recovery (403/429/ambiguous/delete).

No Telegram message is sent: urlopen is a fake transport and the
clock is fake. Run: python3 scripts/test_final_send_recovery.py
"""
import contextlib
import importlib.util
import io
import json
import os
import socket
import ssl
import sys
import tempfile
import threading
import urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
ROOT = tempfile.mkdtemp(prefix="bridge-final-recovery-")
STATE = os.path.join(ROOT, "state")
os.makedirs(STATE)
os.environ.update({
    "ALLOWED_USER_ID": "111",
    "BRIDGE_DIR": ROOT,
    "QUEUE_PATH": os.path.join(STATE, "queue.jsonl"),
    "STATE_PATH": os.path.join(STATE, "listener-state.json"),
    "INBOX_DIR": os.path.join(ROOT, "inbox"),
    "TYPING_PATH": os.path.join(STATE, "typing.json"),
    "STATUS_PATH": os.path.join(STATE, "status.json"),
    "REPLIED_PATH": os.path.join(STATE, "replied.jsonl"),
})
os.environ.pop("BRIDGE_STATE_DIR", None)
os.environ.pop("BRIDGE_VOICE_REPLY", None)

PASS, FAIL = [], []
def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("PASS " if cond else "FAIL ") + name +
          (f" :: {detail}" if detail and not cond else ""))

def load(name, filename):
    spec = importlib.util.spec_from_file_location(
        name, os.path.join(HERE, filename))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

S = load("send_final_recovery", "send-telegram.py")
L = load("listener_final_recovery", "listener.py")

T0 = 1_800_000_000.0
CLOCK = [T0]
S._now = lambda: CLOCK[0]
L._now = lambda: CLOCK[0]
S.api_url = lambda method: "https://api.telegram.org/botX/" + method
L.api_url = lambda method: "https://api.telegram.org/botX/" + method
S.ensure_refresher = lambda: None
L.ensure_typing_process = lambda: None
S.synthesize_voice = lambda text, **kw: b"ogg-bytes"
TIMING = []
S._timing_record = lambda stage, for_id, retry=0: TIMING.append(
    (stage, str(for_id)))
L._timing_record = lambda stage, ids, retry=0, ts=None: TIMING.append(
    (stage, [str(i) for i in ids]))
L._ack_reaction = lambda *a, **kw: True

CALLS = []      # (method, payload-text)
OUTCOMES = []   # dict | ("http", code, body) | exception | ("raw", body)

class FakeResp:
    def __init__(self, body):
        self._buf = io.BytesIO(body)
    def __enter__(self):
        return self
    def __exit__(self, *a):
        return False
    def read(self, n=-1):
        return self._buf.read(n)

def fake_urlopen(req, timeout=0):
    url = req.full_url if hasattr(req, "full_url") else str(req)
    method = url.rstrip("/").split("/")[-1]
    data = getattr(req, "data", b"") or b""
    CALLS.append((method, data.decode("utf-8", "replace")))
    if not OUTCOMES:
        raise AssertionError(f"no fake outcome queued for {method}")
    outcome = OUTCOMES.pop(0)
    if isinstance(outcome, BaseException):
        raise outcome
    if isinstance(outcome, tuple) and outcome[0] == "http":
        _, code, body = outcome
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode()
        elif isinstance(body, str):
            body = body.encode()
        raise urllib.error.HTTPError(url, code, "err", None,
                                     io.BytesIO(body))
    if isinstance(outcome, tuple) and outcome[0] == "raw":
        return FakeResp(outcome[1].encode())
    return FakeResp(json.dumps(outcome).encode())

S.urllib.request.urlopen = fake_urlopen

def ok(mid=900):
    return {"ok": True, "result": {"message_id": mid}}

def http(code, retry_after=None, desc=None):
    body = {"ok": False, "error_code": code,
            "description": desc or f"error {code} hsurr:SECRETXYZ "
                                   "bot123456789:ABCdef_secret"}
    if retry_after is not None:
        body["parameters"] = {"retry_after": retry_after}
    return ("http", code, body)

def reset(now=T0):
    CLOCK[0] = now
    for name in os.listdir(STATE):
        path = os.path.join(STATE, name)
        if os.path.isfile(path):
            os.unlink(path)
    CALLS.clear(); OUTCOMES.clear(); TIMING.clear()
    S._BATCH_CACHE.clear(); S._VOICE_WANT_CACHE.clear()
    S._STYLE_CACHE.clear()
    S.api_url = lambda method: "https://api.telegram.org/botX/" + method

def write_jsonl(path, rows):
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

def read_jsonl(path):
    if not os.path.exists(path):
        return []
    return [json.loads(x) for x in open(path) if x.strip()]

def attempts(for_id):
    return S._read_attempts(S.REPLIED_PATH, str(for_id))

def latest(for_id):
    rows = attempts(for_id)
    return rows[-1] if rows else {}

def pending():
    return S._read_delete_pending()

def status_deleted_count():
    return sum(1 for stage, _ in TIMING if stage == "status_deleted")

def run_main(argv):
    sys.argv = ["send-telegram.py"] + argv
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = S.main()
    lines = [x for x in buf.getvalue().splitlines() if x.strip()]
    return rc, (json.loads(lines[-1]) if lines else {})

def send_text(for_id, text="hello"):
    return run_main(["text", "111", "--for", str(for_id), text])

def methods(name=None):
    rows = [m for m, _ in CALLS]
    return rows.count(name) if name else rows

# --- 1) transport normalization: call/_tg_file/api -------------------
reset()
for code in (400, 401, 403, 404, 500, 502, 503):
    OUTCOMES.append(http(code))
    out = S.call("sendMessage", {"chat_id": 111, "text": "x"})
    check(f"call HTTP {code} normalized definite/ambiguous",
          out["ok"] is False and out["error_code"] == code
          and out["parameters"] == {}
          and out["_transport"]["ambiguous"] is (code >= 500)
          and "SECRETXYZ" not in str(out)
          and "ABCdef_secret" not in str(out), str(out))
OUTCOMES.append(http(429, retry_after=17))
out = S.call("sendMessage", {"chat_id": 111, "text": "x"})
check("call HTTP 429 retry_after=17 exact",
      out["error_code"] == 429
      and out["parameters"]["retry_after"] == 17.0, str(out))
OUTCOMES.append(("http", 403, "Forbidden hsurr:SECRETXYZ"))
out = S.call("sendMessage", {"chat_id": 111, "text": "x"})
check("call HTTP 403 non-JSON definite, redacted",
      out["error_code"] == 403
      and out["_transport"]["ambiguous"] is False
      and "SECRETXYZ" not in str(out), str(out))
OUTCOMES.append(http(403))
out = S._tg_file("sendVoice", {"chat_id": 111}, "voice",
                 "voice.ogg", "audio/ogg", b"ogg")
check("_tg_file HTTP 403 normalized",
      out["ok"] is False and out["error_code"] == 403, str(out))
OUTCOMES.append(http(429, retry_after=17))
out = L.api("sendMessage", {"chat_id": 111, "text": "x"})
check("listener api HTTP 429 normalized",
      out["error_code"] == 429
      and out["parameters"]["retry_after"] == 17.0, str(out))
OUTCOMES.append(("http", 403, "nope hsurr:SECRETXYZ"))
out = L.api("deleteMessage", {"chat_id": 111, "message_id": 1})
check("listener api HTTP 403 non-JSON definite",
      out["error_code"] == 403
      and out["_transport"]["ambiguous"] is False
      and "SECRETXYZ" not in str(out), str(out))

# credential failure is pre-dispatch held_access material
reset()
def bad_cred(method):
    raise RuntimeError("vault hsurr:SECRETXYZ unavailable")
S.api_url = bad_cred
out = S.call("sendMessage", {"chat_id": 111, "text": "x"})
check("credential failure pre-dispatch, redacted, 0 dispatch",
      out["_transport"] == {"kind": "credential",
                            "phase": "pre_dispatch",
                            "ambiguous": False}
      and "SECRETXYZ" not in str(out) and not CALLS, str(out))
reset()

# --- 2) exception classification -------------------------------------
for name, exc, kind, phase, amb in [
        ("dns", socket.gaierror("no dns"), "dns", "pre_dispatch", False),
        ("refused", ConnectionRefusedError("refused"), "refused",
         "pre_dispatch", False),
        ("tls", ssl.SSLError("tls"), "tls", "post_dispatch", True),
        ("tls-cert", ssl.SSLCertVerificationError("cert"), "tls", "pre_dispatch", False),
        ("timeout", TimeoutError("slow"), "timeout",
         "post_dispatch", True),
        ("reset", ConnectionResetError("reset"), "reset",
         "post_dispatch", True),
        ("eof", EOFError("eof"), "eof", "post_dispatch", True)]:
    OUTCOMES.append(urllib.error.URLError(exc)
                    if name in ("dns", "refused", "tls", "tls-cert") else exc)
    out = S.call("sendMessage", {"chat_id": 111, "text": "x"})
    check(f"exception {name} -> {kind}/{phase}",
          out["_transport"]["kind"] == kind
          and out["_transport"]["phase"] == phase
          and out["_transport"]["ambiguous"] is amb, str(out))
OUTCOMES.append(("raw", "this is not json"))
out = S.call("sendMessage", {"chat_id": 111, "text": "x"})
check("invalid JSON after dispatch ambiguous",
      out["_transport"]["kind"] == "invalid_json"
      and out["_transport"]["ambiguous"] is True, str(out))

# --- 3) final outcomes ------------------------------------------------
reset()
for i in range(3):
    OUTCOMES.append(http(400))
    rc, out = send_text(10)
    check(f"400 attempt {i+1} failed/terminal",
          rc == 1 and out["state"] == (
              "failed" if i < 2 else "failed-terminal"), str(out))
rc, out = send_text(10)
check("400 cap 3: 4th locked ok:false, 0 dispatch",
      rc == 1 and out["ok"] is False and methods("sendMessage") == 3)

reset()
OUTCOMES.append(http(404)); rc, out = send_text(11)
check("404 failed counts toward cap",
      out["state"] == "failed" and latest(11)["error_code"] == 404)

# 401 Unauthorized is permanent (invalid token): terminal, no wake loop.
reset()
OUTCOMES.append(http(401)); rc, out = send_text(12)
check("401 failed-terminal, no retry",
      out["state"] == "failed-terminal"
      and latest(12)["next_retry"] is None, str(out))
rc, out = send_text(12)
check("401 terminal: 0 further dispatch",
      rc == 1 and out["ok"] is False and methods("sendMessage") == 1)
# 403 generic/credential is transient: held_access escalating cooldown.
reset()
OUTCOMES.append(http(403)); rc, out = send_text(12)
rec = latest(12)
check("403 held_access cooldown, no cap count",
      out["state"] == "held_access"
      and rec["next_retry"] == T0 + 30
      and S._failed_count(attempts(12)) == 0, str(rec))
rc, out = send_text(12)
check("403 before cooldown 0 dispatch ok:false",
      rc == 1 and out["ok"] is False
      and methods("sendMessage") == 1)
CLOCK[0] = T0 + 30
OUTCOMES.append(ok(901)); rc, out = send_text(12)
check("403 access restored: exactly 1 retry, sent",
      rc == 0 and out["ok"] is True
      and methods("sendMessage") == 2)

reset()
OUTCOMES.append(http(429, retry_after=17)); rc, out = send_text(13)
check("429 rate_limited next_retry exact +17, no cap count",
      out["state"] == "rate_limited"
      and latest(13)["next_retry"] == T0 + 17
      and latest(13)["retry_after"] == 17.0
      and S._failed_count(attempts(13)) == 0)
CLOCK[0] = T0 + 16.999
rc, out = send_text(13)
check("429 at +16.999: 0 dispatch", methods("sendMessage") == 1
      and rc == 1 and out["ok"] is False)
CLOCK[0] = T0 + 17
OUTCOMES.append(ok(902)); rc, out = send_text(13)
check("429 at +17: exactly 1 dispatch, sent",
      rc == 0 and methods("sendMessage") == 2)

for code in (500, 502, 503):
    reset()
    OUTCOMES.append(http(code)); rc, out = send_text(14)
    check(f"{code} ambiguous_held, 0 auto retry",
          out["state"] == "ambiguous_held"
          and out["resolution_required"] is True
          and latest(14)["next_retry"] is None)
    rc, out = send_text(14)
    check(f"{code} retry locked ok:false, 0 dispatch",
          rc == 1 and out["ok"] is False
          and methods("sendMessage") == 1)

reset()
OUTCOMES.append(urllib.error.URLError(socket.gaierror("dns")))
rc, out = send_text(15)
check("pre-dispatch network failed_retryable backoff 5",
      out["state"] == "failed_retryable"
      and latest(15)["next_retry"] == T0 + 5
      and latest(15)["phase"] == "pre_dispatch")
CLOCK[0] = T0 + 5
OUTCOMES.append(ok(903)); rc, out = send_text(15)
check("failed_retryable retry after backoff sent",
      rc == 0 and methods("sendMessage") == 2)

for name, exc in [("timeout", TimeoutError("t")),
                  ("reset", ConnectionResetError("r")),
                  ("eof", EOFError("e"))]:
    reset(); OUTCOMES.append(exc); rc, out = send_text(16)
    check(f"final {name} ambiguous_held",
          out["state"] == "ambiguous_held", str(out))
reset(); OUTCOMES.append(("raw", "not json")); rc, out = send_text(16)
check("final invalid JSON ambiguous_held",
      out["state"] == "ambiguous_held")

reset()
S.api_url = bad_cred
rc, out = send_text(17)
check("final credential held_access, 0 dispatch",
      out["state"] == "held_access" and not CALLS
      and latest(17)["error_kind"] == "credential")
reset(); CLOCK[0] = T0 + 31
# attempts were reset away; credential path already proven above

# attempt record shape
reset(); OUTCOMES.append(http(403)); send_text(18)
rec = latest(18)
check("attempt record backward-compatible fields",
      all(k in rec for k in ("for", "ts", "state", "attempt_id",
                             "phase", "error_code", "retry_after",
                             "next_retry", "owner_pid", "deadline",
                             "intro_message_id"))
      and rec["attempt_id"] and rec["owner_pid"] == os.getpid(),
      str(rec))

# --- 4) death: reserved / dispatching / fresh + resolve --------------
reset()
S._record_attempt(S.REPLIED_PATH, "20", "sending",
                  attempt_id="dead-reserved", phase="reserved",
                  deadline=T0 - 1, now=T0 - 200)
OUTCOMES.append(ok(904)); rc, out = send_text(20)
check("expired reserved retryable: 1 dispatch sent",
      rc == 0 and methods("sendMessage") == 1)

reset()
S._record_attempt(S.REPLIED_PATH, "21", "sending",
                  attempt_id="dead-dispatching", phase="dispatching",
                  deadline=T0 - 1, now=T0 - 200)
rc, out = send_text(21)
check("expired dispatching -> ambiguous_held only, 0 dispatch",
      rc == 1 and out["ok"] is False and not CALLS
      and latest(21)["state"] == "ambiguous_held")

reset()
S._record_attempt(S.REPLIED_PATH, "22", "sending",
                  attempt_id="fresh", phase="dispatching",
                  deadline=T0 + 180, now=T0)
rc, out = send_text(22)
check("fresh sending locked ok:false, 0 dispatch",
      rc == 1 and out["ok"] is False and not CALLS)

def ambiguous_for(fid):
    reset()
    OUTCOMES.append(http(500)); send_text(fid)
    CALLS.clear()

ambiguous_for(23)
rc, out = run_main(["resolve-final", "111", "--for", "999",
                    "confirmed-sent"])
check("resolve wrong --for refused, state unchanged",
      rc == 1 and latest(23)["state"] == "ambiguous_held"
      and not CALLS)
rc, out = run_main(["resolve-final", "111", "--for", "23",
                    "confirmed-sent"])
check("resolve confirmed-sent: 0 sends, terminal sent",
      rc == 0 and not CALLS and latest(23)["state"] == "sent"
      and any(str(r.get("for")) == "23"
              for r in read_jsonl(S.REPLIED_PATH)))
rc, out = send_text(23)
check("after confirmed-sent duplicate ok, 0 dispatch",
      rc == 0 and out.get("duplicate") is True and not CALLS)

ambiguous_for(24)
rc, out = run_main(["resolve-final", "111", "--for", "24",
                    "confirmed-not-sent"])
check("resolve confirmed-not-sent grants exactly 1",
      rc == 0 and out.get("granted_attempts") == 1 and not CALLS)
OUTCOMES.append(ok(905)); rc, out = send_text(24)
check("confirmed-not-sent: exactly 1 new dispatch, sent",
      rc == 0 and methods("sendMessage") == 1)
rc, out = send_text(24)
check("after granted attempt duplicate, 0 more dispatch",
      out.get("duplicate") is True and methods("sendMessage") == 1)

ambiguous_for(25)
rc, out = run_main(["resolve-final", "111", "--for", "25",
                    "abandon"])
check("resolve abandon -> failed-terminal, 0 sends",
      rc == 0 and not CALLS
      and latest(25)["state"] == "failed-terminal")
rc, out = send_text(25)
check("after abandon locked ok:false, 0 dispatch",
      rc == 1 and out["ok"] is False and not CALLS)

# --- 5) concurrency: 2 senders, exactly 1 dispatch --------------------
reset()
real_tg = S._tg
entered = threading.Event(); release = threading.Event()
dispatches = []
def blocking_tg(method, params):
    dispatches.append(method)
    entered.set()
    release.wait(10)
    return {"ok": True, "result": {"message_id": 906}}
S._tg = blocking_tg
emitted = []
real_emit = S._emit
S._emit = lambda obj: emitted.append(obj)
sys.argv = ["send-telegram.py", "text", "111", "--for", "26", "hi"]
results = []
t1 = threading.Thread(target=lambda: results.append(S.main()))
t1.start()
entered.wait(10)
rc2 = S.main()   # second sender while first is dispatching
release.set(); t1.join(10)
S._tg = real_tg; S._emit = real_emit
check("concurrent 2 senders: exactly 1 dispatch, loser ok:false",
      len(dispatches) == 1 and results == [0] and rc2 == 1
      and any(o.get("ok") is False for o in emitted),
      f"dispatches={dispatches} results={results} rc2={rc2}")

# --- 6) intro + voice --------------------------------------------------
def voice_batch(fid):
    write_jsonl(os.path.join(STATE, f"claimed-{int(T0)}-v.jsonl"),
                [{"message_id": fid, "reply_for": str(fid),
                  "chat_id": 111, "attachment": "voice",
                  "transcript": "سلام"}])
    S._BATCH_CACHE.clear(); S._VOICE_WANT_CACHE.clear()

reset(); voice_batch(30)
long_text = "متن طولانی " * 80
OUTCOMES += [ok(910), http(403)]
rc, out = run_main(["text", "111", "--for", "30", long_text])
check("intro ok + text 403 held, intro id stored",
      out["state"] == "held_access"
      and out["intro_message_id"] == 910
      and methods("sendVoice") == 1
      and methods("sendMessage") == 1, str(out))
CLOCK[0] = T0 + 31
OUTCOMES.append(ok(911))
rc, out = run_main(["text", "111", "--for", "30", long_text])
check("intro retry only text: intro total 1, text sent",
      rc == 0 and methods("sendVoice") == 1
      and methods("sendMessage") == 2
      and out["intro_message_id"] == 910)

reset(); voice_batch(31)
OUTCOMES.append(http(403))
rc, out = run_main(["voice", "111", "--for", "31", "جواب کوتاه"])
check("voice 403: no immediate text fallback",
      out["state"] == "held_access"
      and methods("sendVoice") == 1
      and methods("sendMessage") == 0)
CLOCK[0] = T0 + 31
OUTCOMES.append(http(429, retry_after=17))
rc, out = run_main(["voice", "111", "--for", "31", "جواب کوتاه"])
check("voice 429: no fallback, rate_limited",
      out["state"] == "rate_limited"
      and methods("sendMessage") == 0)
CLOCK[0] = T0 + 48
OUTCOMES.append(http(500))
rc, out = run_main(["voice", "111", "--for", "31", "جواب کوتاه"])
check("voice 5xx: no fallback, ambiguous_held",
      out["state"] == "ambiguous_held"
      and methods("sendMessage") == 0)
run_main(["resolve-final", "111", "--for", "31",
          "confirmed-not-sent"])
OUTCOMES += [http(400), ok(912)]
rc, out = run_main(["voice", "111", "--for", "31", "جواب کوتاه"])
check("voice 400: exactly 1 text fallback, sent",
      rc == 0 and out.get("voice_fallback_text") is True
      and methods("sendMessage") == 1, str(out))

# --- 7) delete: all 9 paths -------------------------------------------
def delete_path_done(name, sid):
    rows = pending()
    check(f"delete path {name}: 1 pending, 0 status_deleted",
          len(rows) == 1 and rows[0]["message_id"] == sid
          and rows[0]["chat_id"] in (111, "111")
          and rows[0]["attempts"] == 1
          and rows[0]["last_error_code"] == 403
          and rows[0]["next_retry"] == CLOCK[0] + 5
          and "for" in rows[0]
          and status_deleted_count() == 0,
          f"pending={rows} timing={TIMING}")
    CLOCK[0] += 5
    OUTCOMES.append(ok(True))
    done = S._sweep_delete_pending(now=CLOCK[0])
    check(f"delete path {name}: sweep success -> 0 pending, "
          "status_deleted after clear",
          done == 1 and pending() == []
          and status_deleted_count() == 1,
          f"done={done} pending={pending()} timing={TIMING}")

# 1 send sweep orphans
reset()
write_jsonl(S.REPLIED_PATH, [{"for": "40", "ts": T0}])
json.dump({"chat_id": 111, "status_message_id": 801,
           "for_message_id": 40}, open(S.STATUS_PATH, "w"))
OUTCOMES.append(http(403)); S._sweep_orphans(111, 40)
check("send sweep keeps tracking file on delete 403",
      os.path.exists(S.STATUS_PATH))
delete_path_done("send-sweep", 801)

# 2 send delete command
reset()
OUTCOMES.append(http(403))
rc, out = run_main(["delete", "111", "--for", "41", "802"])
check("send delete command 403 ok:false pending",
      rc == 1 and out["delete_pending"] is True)
delete_path_done("send-delete-cmd", 802)

# 3 listener sweep orphans
reset()
write_jsonl(L.REPLIED_PATH, [{"for": "42", "ts": T0}])
json.dump({"chat_id": 111, "status_message_id": 803,
           "for_message_id": 42}, open(L.STATUS_PATH, "w"))
OUTCOMES.append(http(403)); L._sweep_orphan_indicators(111, 42)
check("listener sweep keeps tracking file on delete 403",
      os.path.exists(L.STATUS_PATH))
delete_path_done("listener-sweep", 803)

# 4 cancel_local_work
reset()
write_jsonl(os.path.join(STATE, "claimed-1-c.jsonl"),
            [{"message_id": 43, "reply_for": "43", "chat_id": 111}])
json.dump({"chat_id": 111, "status_message_id": 804,
           "for_message_id": 43}, open(L.STATUS_PATH, "w"))
OUTCOMES.append(http(403)); L.cancel_local_work(44)
delete_path_done("cancel", 804)

# 5 handle_callback old bubble (pending before overwrite)
reset()
json.dump({"chat_id": 111, "status_message_id": 805,
           "for_message_id": 44}, open(L.STATUS_PATH, "w"))
OUTCOMES += [ok(True), http(403), ok(806), ok(True)]
L.handle_callback(
    {"id": "cb1", "from": {"id": 111}, "data": "x",
     "message": {"message_id": 44, "chat": {"id": 111,
                                           "type": "private"}}},
    None, 55)
check("callback status overwritten only after pending durable",
      json.load(open(L.STATUS_PATH))["status_message_id"] == 806
      and len(pending()) == 1)
delete_path_done("callback-old", 805)

# 6 handle_message old bubble
reset()
json.dump({"chat_id": 111, "status_message_id": 807,
           "for_message_id": 45}, open(L.STATUS_PATH, "w"))
OUTCOMES += [http(403), ok(808), ok(True)]
L.handle_message({"message_id": 46, "chat": {"id": 111,
                                            "type": "private"},
                  "from": {"id": 111}, "text": "سلام"}, None, 56)
check("handle_message status overwritten after pending",
      json.load(open(L.STATUS_PATH))["status_message_id"] == 808
      and len(pending()) == 1)
delete_path_done("handle-old", 807)

# 7 handle_message just-created bubble (replied mid-create)
reset()
real_replied = L._message_replied
seq = [False, False, True]
L._message_replied = lambda mid: seq.pop(0) if seq else True
OUTCOMES += [ok(809), http(403)]
try:
    L.handle_message({"message_id": 47, "chat": {"id": 111,
                                                "type": "private"},
                      "from": {"id": 111}, "text": "سلام"}, None, 57)
finally:
    L._message_replied = real_replied
delete_path_done("handle-just-created", 809)

# 8/9 drain_cf_queue (pending before ack)
def drain_with(item):
    acks = []
    pending_at_ack = []
    def fake_bridge(path, method="GET", body=None, timeout=10):
        if path == "/health":
            return {"pending": True}
        if path.startswith("/queue?"):
            return {"items": [item], "has_more": False}
        if path == "/queue/ack":
            acks.append(body)
            pending_at_ack.append(len(pending()))
            return {}
        return {}
    real = L._bridge_req
    L._bridge_req = fake_bridge
    try:
        L.drain_cf_queue()
    finally:
        L._bridge_req = real
    return acks, pending_at_ack

reset()
write_jsonl(L.REPLIED_PATH, [{"for": "48", "ts": T0}])
OUTCOMES.append(http(403))
acks, at_ack = drain_with(
    {"id": 1, "message_id": 48, "chat_id": 111, "user_id": 111,
     "text": "x", "status_message_id": 810})
check("drain known: pending durable before ack",
      acks and at_ack == [1], f"acks={acks} at_ack={at_ack}")
delete_path_done("drain-known", 810)

reset()
OUTCOMES += [http(403), ok(812), ok(True)]
acks, at_ack = drain_with(
    {"id": 2, "message_id": 49, "chat_id": 111, "user_id": 111,
     "text": "سلام", "status_message_id": 811})
check("drain new: pending durable before ack",
      acks and at_ack == [1], f"acks={acks} at_ack={at_ack}")
delete_path_done("drain-new", 811)

# two bubbles at once + backoff ladder
reset()
OUTCOMES += [http(403), http(403)]
S._delete_message_tracked(111, 901, for_id=50, now=T0)
S._delete_message_tracked(111, 902, for_id=51, now=T0)
check("two bubbles tracked simultaneously",
      len(pending()) == 2 and status_deleted_count() == 0)
CLOCK[0] = T0 + 5
OUTCOMES += [ok(True), ok(True)]
done = S._sweep_delete_pending(now=CLOCK[0])
check("two bubbles sweep success -> 0 pending, 2 status_deleted",
      done == 2 and pending() == [] and status_deleted_count() == 2)

reset()
waits = []
for _ in range(5):
    OUTCOMES.append(http(403))
    out = S._delete_message_tracked(111, 903, for_id=52, now=T0,
                                    force=True)
    waits.append(out["pending"]["next_retry"] - T0)
check("delete backoff 5/15/60/300/300",
      waits == [5, 15, 60, 300, 300], str(waits))
OUTCOMES.append(("http", 400,
                 {"ok": False, "error_code": 400,
                  "description": "Bad Request: message to delete "
                                 "not found"}))
out = S._delete_message_tracked(111, 903, for_id=52, now=T0,
                                force=True)
check("delete not-found clears pending + status_deleted",
      out["ok"] is True and pending() == []
      and status_deleted_count() == 1)

# --- 8) listener terminal / requeue ------------------------------------
def claimed_batch(fid):
    path = os.path.join(STATE, f"claimed-{int(T0)}-x.jsonl")
    write_jsonl(path, [{"message_id": fid, "reply_for": str(fid),
                        "chat_id": 111, "text": "x"}])
    json.dump({"claimed_at": int(T0), "lease_secs": 900},
              open(path + ".lease", "w"))
    return path

def queue_ids():
    return [str(r.get("reply_for"))
            for r in read_jsonl(L.QUEUE_PATH)]

def claimed_count():
    import glob as _g
    return len(_g.glob(os.path.join(STATE, "claimed-*.jsonl")))

def processing_count():
    import glob as _g
    return len(_g.glob(os.path.join(STATE, "processing-*.jsonl")))

for state, next_retry, due_at in [
        ("held_access", T0 + 30, T0 + 30),
        ("rate_limited", T0 + 17, T0 + 17),
        ("failed", T0 + 5, T0 + 5),
        ("failed_retryable", T0 + 5, T0 + 5)]:
    reset(); claimed_batch(60)
    S._record_attempt(S.REPLIED_PATH, "60", state,
                      next_retry=next_retry, now=T0)
    L._claimer_cycle(due_at - 0.001)
    check(f"listener {state} before next_retry: no archive/requeue",
          claimed_count() == 1 and not queue_ids()
          and processing_count() == 0)
    L._claimer_cycle(due_at)
    check(f"listener {state} at next_retry: exactly 1 requeue",
          queue_ids() == ["60"] and claimed_count() == 0
          and processing_count() == 0
          and L._claim_retries(STATE, ["60"]) == 0,
          f"queue={queue_ids()} claimed={claimed_count()}")

reset(); claimed_batch(61)
S._record_attempt(S.REPLIED_PATH, "61", "ambiguous_held", now=T0)
L._claimer_cycle(T0 + 1000)
check("listener ambiguous_held never silently archived/requeued",
      claimed_count() == 1 and not queue_ids()
      and processing_count() == 0)

for state in ("sent", "failed-terminal"):
    reset(); claimed_batch(62)
    S._record_attempt(S.REPLIED_PATH, "62", state, now=T0)
    L._claimer_cycle(T0 + 10)
    check(f"listener {state} terminal archived",
          claimed_count() == 0 and processing_count() == 1
          and not queue_ids())

reset(); claimed_batch(63)
S._record_attempt(S.REPLIED_PATH, "63", "resolved_not_sent", now=T0)
L._claimer_cycle(T0 + 1)
check("listener resolved_not_sent requeues for granted attempt",
      queue_ids() == ["63"] and claimed_count() == 0)

reset(); claimed_batch(64)
S._record_attempt(S.REPLIED_PATH, "64", "sending", phase="reserved",
                  deadline=T0 + 180, now=T0)
L._claimer_cycle(T0 + 181)
check("listener expired reserved requeues",
      queue_ids() == ["64"] and claimed_count() == 0)

reset(); claimed_batch(65)
S._record_attempt(S.REPLIED_PATH, "65", "sending",
                  phase="dispatching", deadline=T0 + 180, now=T0)
L._claimer_cycle(T0 + 1000)
check("listener expired dispatching blocked, not archived",
      claimed_count() == 1 and not queue_ids()
      and processing_count() == 0)

print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
if FAIL:
    print("FAILED:", ", ".join(FAIL))
sys.exit(1 if FAIL else 0)
