#!/usr/bin/env python3
"""Dry tests for the 1.9.19 independent-review fixes.

Covers P1-2 (outbox lock on _tg_file, editMessageReplyMarkup),
P2-1 (>4096 voice answer), P2-2 (worker wake email), P2-3 (retry
counter across a merge), P2-4 (status bubble recreate), P2-5 (tone
false positives), P2-6 (canonical state dir), P2-7 (batch cache /
processing cap), P2-8 (worker alarm + pulse error), B-6 (text-only
switch) and P2-10 (import without dynamic_credentials).
No Telegram message is sent: every network call is faked.
Run: python3 scripts/test_review_fixes.py
"""
import fcntl
import importlib.util
import json
import os
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
TMP = tempfile.mkdtemp(prefix="bridge-review-test-")
STATE = os.path.join(TMP, "state")
OTHER = os.path.join(TMP, "other")
os.makedirs(STATE)
os.makedirs(OTHER)
os.environ.update({
    "ALLOWED_USER_ID": "111",
    "BRIDGE_DIR": TMP,
    "QUEUE_PATH": os.path.join(STATE, "queue.jsonl"),
    "STATE_PATH": os.path.join(STATE, "listener-state.json"),
    "INBOX_DIR": os.path.join(TMP, "inbox"),
    "TYPING_PATH": os.path.join(STATE, "typing.json"),
    "STATUS_PATH": os.path.join(STATE, "status.json"),
    "REPLIED_PATH": os.path.join(STATE, "replied.jsonl"),
})
os.environ.pop("BRIDGE_STATE_DIR", None)
os.environ.pop("BRIDGE_VOICE_REPLY", None)

PASS = []
FAIL = []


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


def try_lock(path):
    fh = open(path, "a+")
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fh, fcntl.LOCK_UN)
        return True
    except OSError:
        return False
    finally:
        fh.close()


def write_jsonl(path, rows):
    with open(path, "w") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


import bridge_locks as locks
S = load("send_telegram_review", "send-telegram.py")
ORIG_TG_FILE = S._tg_file
L = load("listener_review", "listener.py")

# --- P1-2: locks on the real file/voice path + reply-markup edits ---
check("editMessageReplyMarkup takes status lock",
      isinstance(locks.lock_for_method("editMessageReplyMarkup",
                                       S.STATUS_PATH, STATE),
                 type(locks.status_lock(S.STATUS_PATH))))
seen = {}
S.api_url = lambda method: "https://api.telegram.org/botX/" + method


class FakeResp:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def fake_urlopen(req, timeout=0):
    seen["outbox_free"] = try_lock(locks.outbox_lock_path(STATE))
    seen["status_free"] = try_lock(locks.status_lock_path(S.STATUS_PATH))
    seen["replied_free"] = try_lock(S.REPLIED_PATH + ".lock")
    return FakeResp()


S.urllib.request.urlopen = fake_urlopen
S.read_json_response = lambda resp: {"ok": True, "result": {"message_id": 7}}
out = S._tg_file("sendVoice", {"chat_id": 111}, "voice", "voice.ogg",
                 "audio/ogg", b"ogg")
check("_tg_file sendVoice ok", out.get("ok") is True)
check("_tg_file holds outbox lock during upload",
      seen.get("outbox_free") is False, str(seen))
check("_tg_file does not hold status lock", seen.get("status_free") is True)
check("outbox free after _tg_file",
      try_lock(locks.outbox_lock_path(STATE)))
S.call("editMessageReplyMarkup", {"chat_id": 111, "message_id": 5})
check("editMessageReplyMarkup holds status lock during call",
      seen.get("status_free") is False and seen.get("outbox_free") is True,
      str(seen))

# --- P2-6: one canonical state dir ---
os.environ["REPLIED_PATH"] = os.path.join(OTHER, "replied.jsonl")
check("sender state dir follows queue, not replied",
      S._state_dir() == STATE, S._state_dir())
check("listener state dir matches sender", L._state_dir() == STATE)
os.environ["BRIDGE_STATE_DIR"] = OTHER
check("BRIDGE_STATE_DIR wins for both",
      S._state_dir() == OTHER and L._state_dir() == OTHER)
os.environ.pop("BRIDGE_STATE_DIR", None)
os.environ["REPLIED_PATH"] = os.path.join(STATE, "replied.jsonl")
S.REPLIED_PATH = os.path.join(STATE, "replied.jsonl")

# --- batch fixtures: voice batch 10,11 ---
write_jsonl(os.path.join(STATE, "claimed-1000-aa.jsonl"), [
    {"message_id": 10, "reply_for": "10", "chat_id": 111, "text": "سلام"},
    {"message_id": 11, "reply_for": "11", "chat_id": 111, "text": "",
     "attachment": "voice", "transcript": "با من حرف بزن"},
])
check("voice batch wants voice", S._reply_wants_voice("11") is True)
check("voice decision cached", "11" in S._VOICE_WANT_CACHE)

# --- B-6: text-only switch ---
os.environ["BRIDGE_VOICE_REPLY"] = "off"
check("text-only: voice batch no longer wants voice",
      S._reply_wants_voice("11") is False)
sent = []
S._tg = lambda method, params: (sent.append((method, params)),
                                {"ok": True, "result": {"message_id": 50}})[1]
S._tg_file = lambda *a: (_ for _ in ()).throw(AssertionError("voice sent"))
sys.argv = ["send-telegram.py", "voice", "111", "--for", "11", "جواب متنی"]
rc = S.main()
check("text-only: explicit voice command sent as text",
      rc == 0 and sent and sent[0][0] == "sendMessage", f"rc={rc} {sent}")
os.environ.pop("BRIDGE_VOICE_REPLY", None)

# --- P2-1: >4096 answer to a voice message refused before intro ---
for name in ("replied.jsonl", "send-attempts.jsonl"):
    try:
        os.unlink(os.path.join(STATE, name))
    except OSError:
        pass
calls = []
S._tg = lambda method, params: (calls.append(method),
                                {"ok": True, "result": {"message_id": 51}})[1]
S._tg_file = lambda *a: (calls.append("file"),
                         {"ok": True, "result": {"message_id": 52}})[1]
S.synthesize_voice = lambda *a, **k: (calls.append("synth"), b"ogg")[1]
sys.argv = ["send-telegram.py", "text", "111", "--for", "11", "x" * 4097]
rc = S.main()
check(">4096 voice answer refused", rc == 2, f"rc={rc}")
check(">4096: no intro synth/send happened", calls == [], str(calls))
check(">4096: --for not consumed",
      not os.path.exists(os.path.join(STATE, "send-attempts.jsonl"))
      and not os.path.exists(os.path.join(STATE, "replied.jsonl")))

# --- replied lock free during synthesis + network; race loses safely ---
lock_seen = {}
def fake_synth(text, on_fallback_notice=None, notice_state=None,
               style_extra=None):
    lock_seen["synth_replied_free"] = try_lock(S.REPLIED_PATH + ".lock")
    return b"ogg"
S.synthesize_voice = fake_synth
def fake_voice_file(method, fields, field, filename, ctype, payload):
    lock_seen["send_replied_free"] = try_lock(S.REPLIED_PATH + ".lock")
    lock_seen["send_outbox_free"] = try_lock(locks.outbox_lock_path(STATE))
    return {"ok": True, "result": {"message_id": 60}}
# restore the real _tg_file lock path by faking only urlopen again
S._tg_file = ORIG_TG_FILE
S.api_url = lambda method: "https://api.telegram.org/botX/" + method
S.urllib.request.urlopen = fake_urlopen
S.read_json_response = lambda resp: {"ok": True, "result": {"message_id": 60}}
sys.argv = ["send-telegram.py", "voice", "111", "--for", "11", "جواب کوتاه"]
rc = S.main()
check("voice final sent", rc == 0, f"rc={rc}")
check("replied lock free during synthesis",
      lock_seen.get("synth_replied_free") is True, str(lock_seen))
check("replied lock free during telegram upload",
      seen.get("replied_free") is True, str(seen))
check("outbox lock held during telegram upload",
      seen.get("outbox_free") is False, str(seen))

# racing duplicate reserving during synthesis: this send must lose
write_jsonl(os.path.join(STATE, "claimed-1001-bb.jsonl"), [
    {"message_id": 20, "reply_for": "20", "chat_id": 111, "text": "x",
     "attachment": "voice", "transcript": "سلام"}])
S._BATCH_CACHE.pop("20", None)
S._VOICE_WANT_CACHE.pop("20", None)
def racing_synth(text, on_fallback_notice=None, notice_state=None,
                 style_extra=None):
    with open(os.path.join(STATE, "send-attempts.jsonl"), "a") as f:
        f.write(json.dumps({"for": "20", "ts": 1, "state": "sending"}) + "\n")
    return b"ogg"
S.synthesize_voice = racing_synth
uploads = []
S.urllib.request.urlopen = lambda req, timeout=0: (
    uploads.append(1), FakeResp())[1]
sys.argv = ["send-telegram.py", "voice", "111", "--for", "20", "جواب"]
rc = S.main()
# Final-send recovery: an unresolved (legacy sending, long expired)
# lock must never return ok:true; it becomes ambiguous_held and
# still uploads nothing.
check("racing duplicate after synthesis locked ok:false, no upload",
      rc == 1 and uploads == [], f"rc={rc} uploads={uploads}")

# --- P2-5: tone false positives ---
check("'با من حرف بزن' is not a tone", S._style_from_text("با من حرف بزن") == "")
check("'با سعید حرف بزن' is not a tone",
      S._style_from_text("با سعید حرف بزن") == "")
check("'صداتو قطع کن' is not a tone", S._style_from_text("صداتو قطع کن") == "")
check("'با شیطنت حرف بزن' is a tone",
      "شیطنت" in S._style_from_text("با شیطنت حرف بزن"))
check("'با لحن عصبانی حرف بزن' is a tone",
      "عصبانی" in S._style_from_text("با لحن عصبانی حرف بزن"))
check("childlike request still detected",
      "بچه" in S._style_from_text("صداتو بچه‌گونه کن"))

# --- P2-4: status bubble recreate only on definite not-found ---
json.dump({"chat_id": 111, "status_message_id": 99, "for_message_id": 30},
          open(S.STATUS_PATH, "w"))
edit_calls = []
def fake_call_notfound(method, params=None, files=None):
    edit_calls.append((method, params or {}))
    if method == "editMessageText":
        return {"ok": False,
                "description": "Bad Request: message to edit not found"}
    return {"ok": True, "result": {"message_id": 100}}
S.call = fake_call_notfound
S._for_replied = lambda for_id: False
S.renew_typing = lambda chat_id, for_id: True
ok = S._edit_live_status(111, 30, "⏳ وضعیت تازه")
status_now = json.load(open(S.STATUS_PATH))
check("dead bubble recreated with same text",
      ok and [c[0] for c in edit_calls][:2] == ["editMessageText", "sendMessage"]
      and edit_calls[1][1].get("text") == "⏳ وضعیت تازه", str(edit_calls))
check("recreated bubble carries glass cancel + status file updated",
      "__cancel__" in (edit_calls[1][1].get("reply_markup") or "")
      and status_now.get("status_message_id") == 100)
check("edit itself preserves glass cancel",
      "__cancel__" in (edit_calls[0][1].get("reply_markup") or ""))
edit_calls.clear()
S.call = lambda method, params=None, files=None: (
    edit_calls.append((method, params or {})),
    {"ok": False, "description": "Bad Request: message is not modified"})[1]
ok = S._edit_live_status(111, 30, "⏳ وضعیت تازه")
check("not-modified edit does not recreate a second bubble",
      ok is False and len(edit_calls) == 1, str(edit_calls))

# --- P2-3: retry counter survives merge ---
json.dump({"10,11": {"retries": 2, "reason": "worker_timeout", "ts": 1,
                     "ids": ["10", "11"]}},
          open(os.path.join(STATE, "telegram-claim-attempts.json"), "w"))
check("merged batch keeps subset retry count",
      L._claim_retries(STATE, ["10", "11", "12"]) == 2)
check("recovery stamp keeps retry count",
      L._claim_retries(STATE, ["99"], items=[
          {"message_id": 99, "_recovery": {"retries": 1}}]) == 1)
check("unrelated batch starts at zero",
      L._claim_retries(STATE, ["77", "78"]) == 0)

# --- P2-7: processing archive capped, batch cached ---
for i in range(60):
    write_jsonl(os.path.join(STATE, f"processing-{2000 + i}.jsonl"),
                [{"message_id": 5000 + i, "reply_for": str(5000 + i)}])
proc = [f for f in S._batch_files() if "processing-" in f]
check("processing scan capped at 50 newest", len(proc) == 50, str(len(proc)))
rows, ids, _retry = S._find_batch("11")
check("claimed batch found without archive scan result",
      ids == ["10", "11"], str(ids))

# --- P2-2 / P2-8: worker static checks ---
worker = open(os.path.join(ROOT, "worker.js")).read()
check("wake email has no placeholder timing ids",
      "timing-first-action <chat_id> --for <reply_for>" not in worker)
check("wake email timing data points at hook payload",
      "timing_ids_in_this_email: none" in worker
      and "stage_data_source: local_hook_payload" in worker)
check("alarm keeps sooner beat alarm (getAlarm guard)",
      worker.count("getAlarm()") >= 2)
check("pulse failure is recorded for health",
      "watchdog_pulse_error" in worker and "console.error" in worker)

# --- B-3/B-4/B-5/B-6 + P2-9 docs ---
readme = open(os.path.join(ROOT, "README.md")).read()
formuse = open(os.path.join(ROOT, "TECHNICAL-REFERENCE.md")).read()
env_example = open(os.path.join(HERE, "bridge.env.example")).read()
check("docs have git clone + zip commands",
      "git clone --branch v" in readme and "muse-telegram-bridge.git" in readme
      in readme and "archive/refs/heads/main.zip" in readme
      and "TECHNICAL-REFERENCE.md" in readme)
check("docs have manual dashboard path",
      "راه دستی داشبورد" in readme and "Cron" in readme
      and "مرجع فنی" in formuse)
check("docs have stt-worker setup",
      all(k in readme for k in ("STT_SECRET", "secret.local.json",
                                "STT_WORKER_URL", "muse-stt"))
      and "محل نگهداری" in formuse)
check("docs have text-only switch",
      "BRIDGE_VOICE_REPLY" in readme and "پاسخ صوتی اختیاری" in formuse)
check("env example defaults voice off, connectors commented",
      'export BRIDGE_VOICE_REPLY="off"' in env_example
      and '\nexport BRIDGE_GEMINI_CONNECTORS=' not in env_example
      and '\nexport BRIDGE_GEMINI_VOICE=' not in env_example)
check("technical reference has no stale health sample",
      '"version":"1.7.0"' not in formuse)
check("technical reference numbers are 35s/600s",
      "۶۰ ثانیه بی‌ضربانی" not in formuse.split("## انتشار")[0]
      and "بعد از ۱۵ دقیقه به صف برمی‌گردد" not in formuse)

# --- P2-10: import without internal credential module ---
probe = os.path.join(TMP, "probe_import.py")
with open(probe, "w") as f:
    f.write(
        "import builtins, importlib.util, os, sys\n"
        "real = builtins.__import__\n"
        "def blocked(name, *a, **k):\n"
        "    if name == 'dynamic_credentials':\n"
        "        raise ImportError('blocked for test')\n"
        "    return real(name, *a, **k)\n"
        "builtins.__import__ = blocked\n"
        "sys.path.insert(0, sys.argv[1])\n"
        "for name, fn in [('l', 'listener.py'), ('s', 'send-telegram.py'),"
        " ('t', 'typing_refresher.py')]:\n"
        "    spec = importlib.util.spec_from_file_location("
        "name, os.path.join(sys.argv[1], fn))\n"
        "    mod = importlib.util.module_from_spec(spec)\n"
        "    spec.loader.exec_module(mod)\n"
        "print('import-ok')\n")
env = dict(os.environ)
r = subprocess.run([sys.executable, probe, HERE], capture_output=True,
                   text=True, env=env, timeout=60)
check("listener/send/typing import without dynamic_credentials",
      r.returncode == 0 and "import-ok" in r.stdout,
      (r.stdout + r.stderr)[-300:])

# transcribe-cf without setup: clear error, no traceback
env2 = dict(os.environ)
env2.pop("STT_WORKER_URL", None)
env2.pop("STT_SECRET_FILE", None)
r = subprocess.run([sys.executable, os.path.join(HERE, "transcribe-cf.py"),
                    os.path.join(TMP, "nope.wav")],
                   capture_output=True, text=True, env=env2, timeout=60)
check("transcribe-cf missing setup is a clear error",
      r.returncode == 2 and "Traceback" not in r.stderr
      and "STT_WORKER_URL" in r.stderr, r.stderr[-300:])

print(f"\nreview fixes: {len(PASS)} pass / {len(FAIL)} fail")
sys.exit(1 if FAIL else 0)
