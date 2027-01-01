#!/usr/bin/env python3
"""Awake-mode Telegram listener: direct getUpdates long polling.

While Muse is awake this replaces the Cloudflare queue: the webhook is OFF
(POST /webhook-off on the bridge) and this script reads Telegram directly,
appending allowlisted messages to a local JSONL queue that Muse's periodic
check (every few seconds) picks up. When Muse sleeps, heartbeats stop and
the bridge Worker's cron watchdog re-arms the webhook, so the next message
queues on Cloudflare and the wake email fires. Telegram allows only one
of webhook / getUpdates: if the webhook is armed while this listener is
running (409 conflict), the listener reclaims Telegram itself — POST
/webhook-off to the bridge, pending updates kept — and resumes polling,
because a running listener means Muse is awake.

Stability: run normally, this script is its own supervisor — it spawns
itself as a child (TG_LISTENER_CHILD=1) and restarts that child within
seconds of any exit, so a crashed/killed listener does not wait for a
throttled external watchdog or flip the bridge into sleep mode
mid-conversation. Typing renewal is belt-and-braces: typing_refresher.py
is a separate process AND this listener runs a typing_watcher thread
that refreshes sendChatAction from TYPING_PATH and resurrects the
refresher if it died. Either alone was not enough — detached processes
can be reaped together with the listener, and a restarted listener that
never resumes typing for the message already being answered leaves the
indicator dead a few seconds in. Every listener (re)start now resumes
typing immediately from TYPING_PATH until the reply lands or it expires.
If your environment offers systemd, run this listener as a service
(Restart=always) so it is not reaped with detached processes at all.

Environment:
  TELEGRAM_CRED   Secure Vault connection id (default custom.telegram-bridge); raw token never in env
  ALLOWED_USER_ID numeric Telegram user id (only this user is queued)
  QUEUE_PATH      default ./telegram-queue.jsonl
  STATE_PATH      default ./telegram-listener-state.json (getUpdates offset)
  INBOX_DIR       default ./telegram-inbox (downloaded attachments <20MB)
  TYPING_PATH     default ./telegram-typing.json (shared with
                  send-telegram.py and typing_refresher.py: while this
                  file exists and has not expired, the standalone
                  typing_refresher.py process and the listener's typing_watcher
                  thread refresh typing every 3s;
                  sending the reply deletes it, so typing stops when the
                  reply lands)
  STATUS_PATH     default ./telegram-status.json (shared with
                  send-telegram.py: live-status message id inside the
                  chat, edited at milestones, deleted when reply lands)
  BRIDGE_URL      bridge Worker base URL (for the awake heartbeat)
  QUEUE_SECRET    bridge queue secret (heartbeat auth; secret store only)
"""
import contextlib
import errno
import fcntl
import glob
import http.client
import json
import os
import re
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

try:
    import bridge_timing as _timing
except Exception:  # timing must never break the listener
    _timing = None
try:
    import bridge_locks as _locks
except Exception:  # lock discipline must never break the listener
    _locks = None


def _timing_record(stage, ids, retry=0, ts=None):
    if _timing is None:
        return
    try:
        _timing.record(stage, ids, retry=retry, ts=ts,
                       state_dir=_state_dir())
    except Exception:
        pass


# --- 1.9.25: self-load config.env before any env read ---
# Root cause of the 2027-01-01 outage: send-telegram.py self-loaded
# config.env since 1.9.14, but listener.py/typing_refresher.py still
# depended on whoever spawned them having sourced it. A watchdog spawn
# with a bare environment died instantly ("ALLOWED_USER_ID env var is
# required", 84 times in the live log), heartbeat went stale, the
# webhook armed, and the owner's message sat in the cloud queue with
# typing/status held. Every long-lived piece now loads the install's
# own config.env itself (beside the file, one level up for the repo
# scripts/ layout, or $BRIDGE_DIR/config.env). Real environment values
# always win; nothing is printed; a missing config still fails closed
# on the allowlist check below, never open.
def _load_bridge_config():
    here = os.path.dirname(os.path.abspath(__file__))
    cands = []
    bd = os.environ.get("BRIDGE_DIR", "").strip()
    if bd:
        cands.append(os.path.join(os.path.expanduser(bd), "config.env"))
    cands += [os.path.join(here, "config.env"),
              os.path.join(here, "..", "config.env")]
    seen = set()
    for cand in cands:
        cand = os.path.normpath(cand)
        if cand in seen or not os.path.isfile(cand):
            continue
        seen.add(cand)
        try:
            lines = open(cand, encoding="utf-8", errors="replace").readlines()
        except Exception:
            continue
        for line in lines:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("export "):
                line = line[7:].strip()
            if "=" not in line:
                continue
            key, _, val = line.partition("=")
            key = key.strip()
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
                continue
            if key in os.environ:
                continue
            val = val.strip()
            if len(val) >= 2 and val[0] == val[-1] and val[0] in "\"'":
                val = val[1:-1]
            def _exp(m):
                name = m.group(1) or m.group(2)
                return os.environ.get(name, m.group(0))
            val = re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)",
                         _exp, val)
            os.environ[key] = os.path.expanduser(val)
        break

try:
    _load_bridge_config()
except Exception:
    pass

# Token never appears here: it lives in Muse Secure Vault as a custom API
# connection (host api.telegram.org, path template /bot{}) and the egress
# proxy swaps the surrogate segment for the real token. TELEGRAM_CRED is
# the connection id the owner created, e.g. custom.telegram-bridge.
# Never put the raw bot token in env, files, chat or logs.
import sys as _sys
_sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
try:
    from dynamic_credentials import (dynamic_credential_entry,
                                     ensure_allowed_url, read_json_response)
except Exception:  # outside Muse (tests, fresh checkout): import must
    # still work; only a real Telegram call needs the credential helper.
    def dynamic_credential_entry(name):
        raise RuntimeError(
            "dynamic_credentials helper is unavailable in this "
            "environment; run inside Muse with the Secure Vault "
            "connection configured")
    def ensure_allowed_url(url, hosts):
        from urllib.parse import urlparse
        if urlparse(url).hostname not in hosts:
            raise RuntimeError("URL host is not allowlisted")
        return url
    def read_json_response(resp):
        return json.loads(resp.read().decode("utf-8", "replace"))

TELEGRAM_CRED = os.environ.get("TELEGRAM_CRED", "custom.telegram-bridge")
TELEGRAM_HOST = "api.telegram.org"


def _loads(line):
    """Per-line JSONL parse (1.3.1): corrupt/non-dict line -> {} so
    one bad line never hides later replied/attempts/queue rows."""
    try:
        rec = json.loads(line)
    except Exception:
        return {}
    return rec if isinstance(rec, dict) else {}

# --- 1.7.0: inline callbacks + reply/forward context ---
def _item_key(item):
    """Exactly-once key for a queue item. Normal messages use numeric
    message_id; each inline-button press uses cb-<update_id> so repeated
    presses on the same bot message stay distinct and never collide with
    the bot message id."""
    if not isinstance(item, dict):
        return None
    key = item.get("reply_for")
    if key is not None and str(key) != "":
        return str(key)
    mid = item.get("message_id")
    return str(mid) if mid is not None else None

def _batch_key(items):
    """Key of the latest item in file order (queue order = arrival order).
    A final reply with this key answers the whole merged batch."""
    keys = [_item_key(i) for i in items if _item_key(i) is not None]
    return keys[-1] if keys else None

def _is_forwarded(msg):
    return isinstance(msg, dict) and any(k in msg for k in (
        "forward_origin", "forward_from", "forward_from_chat",
        "forward_sender_name", "forward_date", "forward_signature"))

def _ctx_person(p):
    if not isinstance(p, dict):
        return None
    name = " ".join(x for x in [p.get("first_name"), p.get("last_name")] if x)
    out = {"id": p.get("id"), "name": name or p.get("title") or None,
           "username": p.get("username"), "is_bot": bool(p.get("is_bot"))}
    return {k: v for k, v in out.items() if v not in (None, "", False)} or None

def _ctx_message(m):
    if not isinstance(m, dict):
        return None
    att = next((f for f in ("document","photo","video","audio","voice",
                            "animation","video_note","sticker") if f in m), None)
    out = {"message_id": m.get("message_id"), "date": m.get("date"),
           "from": _ctx_person(m.get("from")),
           "text": str(m.get("text") or m.get("caption") or "")[:1000] or None,
           "attachment": att}
    return {k: v for k, v in out.items() if v not in (None, "")} or None

def _message_context(msg):
    """Reply/quote/forward context (1.7.0), bounded and secret-free."""
    if not isinstance(msg, dict):
        return None
    if isinstance(msg.get("_context"), dict) and msg["_context"]:
        return msg["_context"]
    ctx = {}
    reply = _ctx_message(msg.get("reply_to_message"))
    if reply:
        ctx["reply_to"] = reply
    quote = msg.get("quote")
    if isinstance(quote, dict) and quote.get("text"):
        ctx["quote"] = {"text": str(quote["text"])[:1000],
                        "position": quote.get("position")}
    ext = msg.get("external_reply")
    if isinstance(ext, dict):
        ctx["external_reply"] = {
            "origin": ext.get("origin"), "chat": _ctx_person(ext.get("chat")),
            "message_id": ext.get("message_id"),
            "text": str(ext.get("text") or ext.get("caption") or "")[:1000] or None}
    origin = msg.get("forward_origin")
    if isinstance(origin, dict):
        fwd = {"type": origin.get("type"), "date": origin.get("date"),
               "sender": _ctx_person(origin.get("sender_user")),
               "sender_name": origin.get("sender_user_name"),
               "chat": _ctx_person(origin.get("chat")),
               "message_id": origin.get("message_id"),
               "signature": origin.get("author_signature")}
        ctx["forward"] = {k: v for k, v in fwd.items() if v not in (None, "")}
    elif _is_forwarded(msg):
        fwd = {"date": msg.get("forward_date"),
               "sender": _ctx_person(msg.get("forward_from")),
               "sender_name": msg.get("forward_sender_name"),
               "chat": _ctx_person(msg.get("forward_from_chat")),
               "message_id": msg.get("forward_from_message_id"),
               "signature": msg.get("forward_signature")}
        ctx["forward"] = {k: v for k, v in fwd.items() if v not in (None, "")}
    return ctx or None

def _button_label(message, data):
    try:
        rows = (message.get("reply_markup") or {}).get("inline_keyboard") or []
        for row in rows:
            for b in row or []:
                if isinstance(b, dict) and b.get("callback_data") == data:
                    return b.get("text")
    except Exception:
        pass
    return None


def api_url(method):
    surrogate = str(dynamic_credential_entry(TELEGRAM_CRED)["surrogate"]).strip()
    url = f"https://{TELEGRAM_HOST}/bot{surrogate}/{method}"
    ensure_allowed_url(url, [TELEGRAM_HOST])
    return url


def file_url(file_path):
    surrogate = str(dynamic_credential_entry(TELEGRAM_CRED)["surrogate"]).strip()
    url = f"https://{TELEGRAM_HOST}/file/bot{surrogate}/{file_path}"
    ensure_allowed_url(url, [TELEGRAM_HOST])
    return url

ALLOWED = int(os.environ.get("ALLOWED_USER_ID", "0") or 0)
QUEUE_PATH = os.environ.get("QUEUE_PATH", "./telegram-queue.jsonl")
STATE_PATH = os.environ.get("STATE_PATH", "./telegram-listener-state.json")
INBOX = os.environ.get("INBOX_DIR", "./telegram-inbox")
MAX_FILE = 20 * 1024 * 1024
TYPING_PATH = os.environ.get("TYPING_PATH", "./telegram-typing.json")
STATUS_PATH = os.environ.get("STATUS_PATH", "./telegram-status.json")
# REPLIED_PATH is send-telegram.py's replied log, used to archive claimed
# batches. The wake hook claims the queue itself (mv to claimed-*.jsonl
# beside QUEUE_PATH) when it wakes an agent: one wake per batch.
REPLIED_PATH = os.environ.get("REPLIED_PATH", "./telegram-replied.jsonl")
if not ALLOWED:
    sys.exit("ALLOWED_USER_ID env var is required")
# Last successful getUpdates return; the heartbeat only proves "awake"
# while polling is actually healthy (a listener stuck on 409 must not
# keep telling the bridge everything is fine).
# 0 = no successful poll yet this run: startup must not fake health
# (a reset-at-start heartbeat suppresses the wake email for a
# transition message nobody has drained yet).
LAST_POLL_OK = [0.0]
HANDLING_UNTIL = [0.0]
LISTENER_STARTED_AT = time.time()
HANDLE_LOCK = threading.Lock()  # poll loop vs CF drain: one intake
HEARTBEAT_LOCK = threading.Lock()  # heartbeat sends stay in snapshot order


def log(msg):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


# --- final-send recovery: normalized transport + delete tracking ---
# api() returns one dict shape; HTTPError bodies are read (bounded,
# redacted) instead of raised, so definite 403/429 answers are
# never mistaken for ambiguous locked finals.
def _now():
    return time.time()

def _redact_text(value, limit=300):
    text = str(value or "")
    text = re.sub(r"hsurr:[A-Za-z0-9_\-.]+", "[redacted]", text)
    text = re.sub(r"bot\d+:[A-Za-z0-9_\-]+", "bot[redacted]", text)
    text = re.sub(r"\b\d{8,}:[A-Za-z0-9_\-]{20,}\b", "[redacted]", text)
    text = text.encode("utf-8", "replace").decode("utf-8", "replace")
    return text[:limit]

def _retry_after_of(obj):
    try:
        params = (obj or {}).get("parameters") or {}
        val = params.get("retry_after")
        if val is None:
            return None
        val = float(val)
        if val != val or val in (float("inf"), float("-inf")):
            return None
        return min(max(val, 0.0), 3600.0)
    except Exception:
        return None

def _normalize_tg_dict(obj, http_code=None):
    if not isinstance(obj, dict):
        return _transport_dict("invalid_json", "post_dispatch", True,
                               "Telegram response was not a JSON object")
    out = dict(obj)
    out["ok"] = bool(obj.get("ok"))
    params = obj.get("parameters")
    out["parameters"] = dict(params) if isinstance(params, dict) else {}
    ra = _retry_after_of(out)
    if ra is not None:
        out["parameters"]["retry_after"] = ra
    if out["ok"]:
        out.pop("_transport", None)
        if "description" in out:
            out["description"] = _redact_text(out.get("description"))
        return out
    code = obj.get("error_code", http_code)
    try:
        code = int(code) if code is not None else None
    except Exception:
        code = http_code
    conflict = bool(http_code and code and int(http_code) != code)
    if conflict:
        code = int(http_code)
    out["error_code"] = code
    out["description"] = _redact_text(
        obj.get("description") or (f"HTTP {code}" if code else "send failed"))
    out["_transport"] = {"kind": "http", "phase": "response",
                         "ambiguous": bool(conflict or (code and code >= 500))}
    return out

def _transport_dict(kind, phase, ambiguous, description,
                    error_code=None, retry_after=None):
    params = {}
    if retry_after is not None:
        params["retry_after"] = float(retry_after)
    return {"ok": False, "error_code": error_code,
            "description": _redact_text(description),
            "parameters": params,
            "_transport": {"kind": kind, "phase": phase,
                           "ambiguous": bool(ambiguous)}}

def _http_error_dict(e):
    code = getattr(e, "code", None)
    body = b""
    try:
        body = e.read(65537) or b""
    except Exception:
        body = b""
    if isinstance(body, str):
        body = body.encode("utf-8", "replace")
    text = body[:65536].decode("utf-8", "replace").strip()
    if text:
        try:
            parsed = json.loads(text)
        except Exception:
            parsed = None
        if isinstance(parsed, dict):
            return _normalize_tg_dict(parsed, http_code=code)
        return _normalize_tg_dict(
            {"ok": False, "error_code": code,
             "description": text or f"HTTP {code}"}, http_code=code)
    return _normalize_tg_dict(
        {"ok": False, "error_code": code,
         "description": f"HTTP {code}"}, http_code=code)

def _exception_dict(e):
    if isinstance(e, urllib.error.HTTPError):
        return _http_error_dict(e)
    reason = getattr(e, "reason", e)
    if isinstance(reason, urllib.error.HTTPError):
        return _http_error_dict(reason)
    msg = _redact_text(f"{type(reason).__name__}: {reason}")
    if isinstance(reason, socket.gaierror):
        return _transport_dict("dns", "pre_dispatch", False, msg)
    if isinstance(reason, ConnectionRefusedError):
        return _transport_dict("refused", "pre_dispatch", False, msg)
    if isinstance(reason, ssl.SSLCertVerificationError):
        return _transport_dict("tls", "pre_dispatch", False, msg)
    if isinstance(reason, ssl.SSLError):
        return _transport_dict("tls", "post_dispatch", True, msg)
    if isinstance(reason, (TimeoutError, socket.timeout)):
        return _transport_dict("timeout", "post_dispatch", True, msg)
    if isinstance(reason, (ConnectionResetError, ConnectionAbortedError,
                           BrokenPipeError)):
        return _transport_dict("reset", "post_dispatch", True, msg)
    if isinstance(reason, (EOFError, http.client.RemoteDisconnected,
                           http.client.IncompleteRead)):
        return _transport_dict("eof", "post_dispatch", True, msg)
    if isinstance(reason, (json.JSONDecodeError, UnicodeDecodeError)) or \
            "not valid JSON" in str(reason) or \
            "not a JSON" in str(reason):
        return _transport_dict("invalid_json", "post_dispatch", True, msg)
    err_no = getattr(reason, "errno", None)
    if err_no in (errno.ECONNREFUSED,):
        return _transport_dict("refused", "pre_dispatch", False, msg)
    if err_no in (errno.ECONNRESET, errno.EPIPE, errno.ECONNABORTED):
        return _transport_dict("reset", "post_dispatch", True, msg)
    if err_no in (errno.ETIMEDOUT,):
        return _transport_dict("timeout", "post_dispatch", True, msg)
    return _transport_dict("unknown", "post_dispatch", True, msg)

DELETE_BACKOFF = (5, 15, 60, 300)
DELETE_MAX_ATTEMPTS = 10
DELETE_TTL_SECONDS = 86400

def _delete_not_found(out):
    desc = str(out.get("description") or "").strip().lower()
    return out.get("error_code") == 400 and \
        desc.endswith("message to delete not found")

def _delete_permanent(out):
    desc = str(out.get("description") or "").strip().lower()
    code = out.get("error_code")
    return (code == 400 and (desc.endswith("message can't be deleted")
            or desc.endswith("chat not found")
            or desc.endswith("message_id_invalid"))) or (
            code == 403 and ("bot was blocked" in desc
            or "bot can't initiate" in desc
            or "user is deactivated" in desc))

def _delete_pending_path():
    return os.path.join(_state_dir(), "delete-pending.json")

def _read_delete_pending():
    try:
        data = json.load(open(_delete_pending_path()))
    except FileNotFoundError:
        return []
    except Exception:
        try:
            os.replace(_delete_pending_path(),
                       _delete_pending_path() + f".corrupt-{int(time.time())}")
        except Exception:
            pass
        return []
    rows = data.get("entries") if isinstance(data, dict) else data
    return [r for r in rows if isinstance(r, dict)] \
        if isinstance(rows, list) else []

def _write_delete_pending(entries):
    path = _delete_pending_path()
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    tmp = f"{path}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    with open(tmp, "w") as f:
        json.dump({"entries": entries}, f, ensure_ascii=False)
        f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)
    try:
        dfd = os.open(parent, os.O_DIRECTORY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except Exception:
        pass

def _delete_pending_locked(mutator):
    path = _delete_pending_path()
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path + ".lock", "a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        entries = _read_delete_pending()
        new_entries, result = mutator(entries)
        if new_entries is not None:
            _write_delete_pending(new_entries)
        return result

def _delete_key(chat_id, message_id):
    return (str(chat_id), str(message_id))

def _delete_message_tracked(chat_id, message_id, for_id=None,
                            now=None, force=False, timeout=10):
    """Central deleteMessage: failure is durably tracked in
    delete-pending.json BEFORE the caller overwrites tracking or
    acks, backoff 5/15/60/300. Only ok/not-found clears pending;
    status_deleted is recorded only after that clear."""
    now = _now() if now is None else float(now)
    if isinstance(chat_id, str) and chat_id.lstrip("-").isdigit():
        chat_id = int(chat_id)
    if isinstance(message_id, str) and message_id.isdigit():
        message_id = int(message_id)
    if chat_id is None or message_id is None:
        return {"ok": False, "error_code": None,
                "description": "delete needs chat_id and message_id",
                "parameters": {}, "delete_pending": False}
    key = _delete_key(chat_id, message_id)
    existing = [r for r in _read_delete_pending()
                if _delete_key(r.get("chat_id"),
                               r.get("message_id")) == key]
    if existing and not force:
        try:
            next_retry = float(existing[0].get("next_retry") or 0)
        except Exception:
            next_retry = 0
        if now < next_retry:
            return {"ok": False,
                    "error_code": existing[0].get("last_error_code"),
                    "description": "delete pending (backoff)",
                    "parameters": {}, "delete_pending": True,
                    "pending": existing[0], "skipped": True}
    try:
        out = api("deleteMessage",
                  {"chat_id": chat_id, "message_id": message_id},
                  timeout=timeout)
        if not isinstance(out, dict):
            out = _transport_dict("invalid_json", "post_dispatch",
                                  True, "delete response not an object")
    except Exception as e:
        out = _exception_dict(e)
    if out.get("ok") or _delete_not_found(out):
        def _clear(entries):
            kept = [r for r in entries
                    if _delete_key(r.get("chat_id"),
                                   r.get("message_id")) != key]
            return (kept if len(kept) != len(entries) else None), True
        _delete_pending_locked(_clear)
        if for_id is not None:
            _timing_record("status_deleted", [str(for_id)])
        result = dict(out)
        result["ok"] = True
        result["delete_pending"] = False
        return result
    prior_attempts = int((existing[0] if existing else {}).get("attempts") or 0)
    created_ts = float((existing[0] if existing else {}).get("created_ts") or now)
    if _delete_permanent(out) or prior_attempts + 1 >= DELETE_MAX_ATTEMPTS \
            or now - created_ts >= DELETE_TTL_SECONDS:
        def _drop(entries):
            kept = [r for r in entries
                    if _delete_key(r.get("chat_id"),
                                   r.get("message_id")) != key]
            return (kept if len(kept) != len(entries) else None), True
        _delete_pending_locked(_drop)
        result = dict(out)
        result["ok"] = False
        result["delete_pending"] = False
        result["delete_terminal"] = True
        return result
    retry_after = _retry_after_of(out)
    def _upsert(entries):
        kept = []
        prior = None
        for r in entries:
            if _delete_key(r.get("chat_id"),
                           r.get("message_id")) == key:
                prior = r
            else:
                kept.append(r)
        attempts = int((prior or {}).get("attempts") or 0) + 1
        backoff = DELETE_BACKOFF[min(attempts - 1,
                                     len(DELETE_BACKOFF) - 1)]
        wait = max(backoff, retry_after or 0)
        entry = {"chat_id": chat_id, "message_id": message_id,
                 "for": (str(for_id) if for_id is not None
                         else (prior or {}).get("for")),
                 "attempts": attempts,
                 "next_retry": now + wait,
                 "last_error_code": out.get("error_code"),
                 "created_ts": (prior or {}).get("created_ts", now),
                 "updated_ts": now}
        kept.append(entry)
        return kept, entry
    entry = _delete_pending_locked(_upsert)
    result = dict(out)
    result["ok"] = False
    result["delete_pending"] = True
    result["pending"] = entry
    return result

def _sweep_delete_pending(now=None, exclude=None):
    """Retry due delete-pending entries; returns successes."""
    now = _now() if now is None else float(now)
    exclude = exclude or set()
    done = 0
    for entry in list(_read_delete_pending()):
        key = _delete_key(entry.get("chat_id"),
                          entry.get("message_id"))
        if key in exclude:
            continue
        try:
            if now < float(entry.get("next_retry") or 0):
                continue
        except Exception:
            pass
        out = _delete_message_tracked(
            entry.get("chat_id"), entry.get("message_id"),
            for_id=entry.get("for"), now=now)
        if out.get("ok"):
            done += 1
    return done

ATTEMPT_DEADLINE_SECONDS = 180

def _effective_attempt_state(rec, now=None):
    if not rec:
        return None
    if isinstance(rec, str):
        rec = {"state": rec}
    state = rec.get("state")
    if state == "ambiguous":
        return "ambiguous_held"
    if state != "sending":
        return state
    now = _now() if now is None else float(now)
    deadline = rec.get("deadline")
    try:
        deadline = float(deadline) if deadline is not None else \
            float(rec.get("ts") or 0) + ATTEMPT_DEADLINE_SECONDS
    except Exception:
        deadline = 0
    if now < deadline:
        return "sending"
    if rec.get("phase") == "reserved":
        return "reserved_expired"
    return "ambiguous_held"

def _attempt_records(state_dir):
    last = {}
    paths = [os.path.join(state_dir, "send-attempts.jsonl")]
    legacy = os.path.join(os.path.dirname(os.path.abspath(REPLIED_PATH)),
                          "send-attempts.jsonl")
    if os.path.abspath(legacy) != os.path.abspath(paths[0]):
        paths.insert(0, legacy)  # legacy first; canonical wins
    for path in paths:
        try:
            for line in open(path):
                if line.strip():
                    rec = _loads(line)
                    if rec.get("for") is not None:
                        k = str(rec.get("for"))
                        prev = last.get(k)
                        if prev is None or float(rec.get("ts") or 0) >= float(prev.get("ts") or 0):
                            last[k] = rec
        except Exception:
            pass
    return last


def api(method, params=None, timeout=70):
    try:
        url = api_url(method)
    except Exception as e:
        return _transport_dict(
            "credential", "pre_dispatch", False,
            f"{type(e).__name__}: {e}", error_code=None)
    data = urllib.parse.urlencode(params or {}).encode()
    req = urllib.request.Request(url, data=data)
    # 1.9.13 deadlock discipline: sends hold the outbox lock only for
    # the real call; status edits/deletes hold the status lock. Fixed
    # order status -> outbox; never the reverse (no AB-BA).
    if globals().get("_locks") is None:
        return _transport_dict("lock", "pre_dispatch", False,
                               "bridge_locks unavailable; refusing unlocked call")
    ctx = _locks.lock_for_method(method, STATUS_PATH, _state_dir())
    try:
        ctx.__enter__()
    except Exception as e:
        return _transport_dict("lock", "pre_dispatch", False,
                               f"{type(e).__name__}: {e}")
    try:
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                out = _normalize_tg_dict(read_json_response(resp))
                if out.get("ok") and method.startswith("send") and \
                        method != "sendChatAction":
                    result = out.get("result") or {}
                    mid = result.get("message_id") if isinstance(result, dict) else None
                    if not isinstance(mid, int):
                        return _transport_dict(
                            "invalid_json", "post_dispatch", True,
                            "Telegram ok without numeric message_id")
                return out
        except urllib.error.HTTPError as e:
            return _http_error_dict(e)
        except Exception as e:
            return _exception_dict(e)
    finally:
        try:
            ctx.__exit__(None, None, None)
        except Exception:
            pass

def load_offset():
    for path in (STATE_PATH, STATE_PATH + ".bak"):
        try:
            return int(json.load(open(path)).get("offset", 0))
        except Exception:
            continue
    return 0


def save_offset(offset):
    tmp = f"{STATE_PATH}.tmp-{os.getpid()}"
    with open(tmp, "w") as f:
        json.dump({"offset": offset}, f)
        f.flush(); os.fsync(f.fileno())
    try:
        if os.path.exists(STATE_PATH):
            os.replace(STATE_PATH, STATE_PATH + ".bak")
    except OSError:
        pass
    os.replace(tmp, STATE_PATH)


def enqueue(item):
    # Lock shared with the hook claim so a message cannot land between
    # the hook reading the payload and mv-ing the queue (it would sit
    # in claimed-* without being in the wake payload).
    lock_path = QUEUE_PATH + ".lock"
    os.makedirs(os.path.dirname(os.path.abspath(QUEUE_PATH)), exist_ok=True)
    with open(lock_path, "a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        # Dedupe redelivery after a crash before offset save.
        raw_mid = item.get("message_id")
        mid = _item_key(item)
        if item.get("kind") in ("callback", "reaction"):
            # A press queued before /cancel is cancelled; a fresh press
            # after /cancel is new intent even on an old bot message.
            tomb_ts = cancel_before_ts()
            item_ts = float(item.get("arrived_at") or item.get("ts") or 0)
            if tomb_ts and item_ts and item_ts <= tomb_ts:
                log(f"cancelled-before callback {mid} ignored"); return False
        elif mid is not None and mid.isdigit() and int(mid) < cancel_before_message_id():
            log(f"cancelled-before message {mid} ignored"); return False
        if mid is not None:
            replied, through = _read_replied(REPLIED_PATH)
            if _is_replied(mid, replied, through):
                log(f"replied message {mid} not re-queued"); return False
        qdir = os.path.dirname(os.path.abspath(QUEUE_PATH))
        if mid is not None:
            for path in ([QUEUE_PATH] + glob.glob(os.path.join(qdir, "claimed-*.jsonl"))
                         + glob.glob(os.path.join(qdir, "processing-*.jsonl"))
                         + glob.glob(os.path.join(qdir, "held-*.jsonl"))):
                try:
                    for line in open(path):
                        if not line.strip(): continue
                        other = _item_key(_loads(line))
                        if other is not None and other == mid:
                            log(f"duplicate message {mid} ignored")
                            return False
                except Exception:
                    pass
        _pend = _pop_pending_reactions()
        if _pend:
            _ctx = item.get("context") if isinstance(item.get("context"), dict) else {}
            _ctx["pending_reactions"] = _pend
            item["context"] = _ctx
        with open(QUEUE_PATH, "a") as f:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        _timing_record("enqueue", [mid] if mid is not None else [])
    # 1.9.28: tell the Worker about the queued-but-unclaimed batch NOW,
    # after the queue lock is released and before save_offset drops
    # Telegram's copy. If the environment freezes here, the Worker
    # already holds unanswered_claimed>=1 and its watchdog wakes the
    # model; if this POST itself fails, the offset is still unsaved
    # and the webhook path redelivers. Never breaks enqueue.
    _post_heartbeat_now()
    return True


def download_file(file_id, name_hint):
    info = api("getFile", {"file_id": file_id}, timeout=15)
    if not info.get("ok"):
        return None, "getFile failed"
    fp = info["result"]["file_path"]
    if (info["result"].get("file_size") or 0) > MAX_FILE:
        return None, "file over 20MB"
    os.makedirs(INBOX, exist_ok=True)
    safe = os.path.basename(name_hint or os.path.basename(fp)) or "file"
    os.makedirs(INBOX, exist_ok=True)
    dest = os.path.join(INBOX, f"{int(time.time())}-{uuid.uuid4().hex[:8]}-{safe}")
    url = file_url(fp)
    total = 0
    try:
        return _download_to(url, dest)
    except Exception as e:
        try: os.unlink(dest)
        except OSError: pass
        return None, f"download failed: {e}"

def _download_to(url, dest):
    total = 0
    part = dest + ".part"
    try:
        return _download_part(url, dest, part)
    except Exception:
        try: os.unlink(part)
        except OSError: pass
        raise

def _download_part(url, dest, part):
    total = 0
    with urllib.request.urlopen(url, timeout=60) as resp, open(part, "wb") as out:
        while True:
            chunk = resp.read(65536)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_FILE:
                out.close(); os.unlink(part)
                return None, "file over 20MB"
            out.write(chunk)
        out.flush(); os.fsync(out.fileno())
    os.replace(part, dest)
    return dest, None



_DETACHED_PROCS = []

def _reap_detached():
    """Explicitly reap exited detached children (typing refresher)
    so they never zombie, without SIGCHLD=SIG_IGN (1.9.24)."""
    alive = []
    for proc in _DETACHED_PROCS:
        try:
            if proc.poll() is None:
                alive.append(proc)
        except Exception:
            pass
    _DETACHED_PROCS[:] = alive

def ensure_typing_process():
    """Start the standalone typing refresher if it is not already running.

    Typing renewal lives outside the listener on purpose: a listener
    death/restart must not freeze the indicator mid-reply.
    typing_refresher.py holds TYPING_PATH + ".lock" for its whole life;
    if the lock is taken, a refresher is already running. Races are
    harmless: the loser of the lock exits immediately. No conflict with
    polling — the refresher only calls sendChatAction, never getUpdates.
    """
    try:
        parent = os.path.dirname(os.path.abspath(TYPING_PATH))
        os.makedirs(parent, exist_ok=True)
        with open(TYPING_PATH + ".lock", "a+") as probe:
            try:
                fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                return  # refresher already running
            fcntl.flock(probe, fcntl.LOCK_UN)
        here = os.path.dirname(os.path.abspath(__file__))
        with open(TYPING_PATH + ".log", "a") as logf:
            proc = subprocess.Popen(
                [sys.executable, os.path.join(here, "typing_refresher.py")],
                stdout=logf, stderr=logf, stdin=subprocess.DEVNULL,
                start_new_session=True, env=os.environ.copy())
        _DETACHED_PROCS.append(proc)
        _reap_detached()
    except Exception:
        pass


def _message_replied(message_id):
    """True when a final reply/cancel for this id is already recorded
    (1.2.3): indicators for a replied id must never (re)appear."""
    if message_id is None:
        return False
    try:
        replied, through = _read_replied(REPLIED_PATH)
    except Exception:
        return False
    return _is_replied(str(message_id), replied, through)


def _owner_batch_active(base):
    """True while base is in the local queue or a claimed batch
    (unanswered owner: its status bubble must be retained, 1.9.13)."""
    try:
        import glob as _g
        state = os.path.dirname(os.path.abspath(QUEUE_PATH))
        for pat in (QUEUE_PATH, os.path.join(state, "claimed-*.jsonl")):
            for path in _g.glob(pat):
                try:
                    for line in open(path):
                        if not line.strip():
                            continue
                        item = _loads(line)
                        if _item_key(item) == str(base):
                            return True
                except Exception:
                    continue
    except Exception:
        return True  # fail safe: retain the bubble
    return False


def _sweep_orphan_indicators(chat_id=None, through_id=None):
    """Delete typing/status indicators whose message is already replied
    (or at/below through_id, the final reply just sent). Indicators for
    a newer, still-unanswered message are never touched. Returns the
    number of indicator files removed."""
    through = None
    if through_id is not None:
        base = str(through_id).removesuffix("-file")
        if base.isdigit():
            through = int(base)
    swept = 0
    _exclude = set()
    for path, key in ((TYPING_PATH, "message_id"),
                      (STATUS_PATH, "for_message_id")):
        try:
            info = json.load(open(path))
        except Exception:
            continue
        mid = info.get(key)
        if mid is None:
            continue
        base = str(mid).removesuffix("-file")
        # 1.9.13: an unanswered owner's bubble is retained while its
        # batch is queued/claimed; a true orphan (owner in neither,
        # nor replied) is swept only after the 120s grace.
        _orphan = False
        if (path == STATUS_PATH and _locks is not None
                and not _message_replied(base)):
            _owner_active = _owner_batch_active(base)
            _orphan = _locks.orphan_due(path, _owner_active)
        if _orphan or _message_replied(base) or (through is not None and base.isdigit()
                                      and int(base) <= through) or (
                through_id is not None and base == str(through_id)):
            if path == STATUS_PATH and info.get("status_message_id"):
                _exclude.add(_delete_key(
                    info.get("chat_id") or chat_id,
                    info["status_message_id"]))
                _out = _delete_message_tracked(
                    info.get("chat_id") or chat_id,
                    info["status_message_id"], for_id=mid)
                if not _out.get("ok"):
                    continue
            try:
                os.unlink(path)
                swept += 1
            except OSError:
                pass
    try:
        _sweep_delete_pending(exclude=_exclude)
    except Exception:
        pass
    return swept


def _indicator_newer_than(message_id):
    """True when typing/status already belong to a newer message: an
    older (re)delivery must not overwrite the newer indicators."""
    if message_id is None or not str(message_id).isdigit():
        return False
    for path, key in ((TYPING_PATH, "message_id"),
                      (STATUS_PATH, "for_message_id")):
        try:
            mid = json.load(open(path)).get(key)
        except Exception:
            continue
        if mid is not None and str(mid).removesuffix("-file").isdigit() \
                and int(str(mid).removesuffix("-file")) > int(message_id):
            return True
    return False


def _dead_letter(record, error):
    """Last-resort preservation (1.2.3): append the raw cloud row to
    dead-letter.jsonl beside the queue, fsynced, so the drain may ack
    a poison row only after the message is preserved somewhere local."""
    try:
        path = os.path.join(_state_dir(), "dead-letter.jsonl")
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open(path, "a") as f:
            f.write(json.dumps({"record": record, "error": str(error)[:300],
                                "ts": int(time.time())},
                               ensure_ascii=False, default=str) + "\n")
            f.flush()
            os.fsync(f.fileno())
        return True
    except Exception:
        return False



def arm_typing(chat_id, message_id, seconds=900):
    """Typing stays on until the reply is sent (send-telegram.py deletes
    TYPING_PATH) or the expiry passes. Only ever armed for an allowlisted
    message, never when idle. Refresh is done by typing_watcher below
    plus the separate typing_refresher.py process. A replied id is
    never re-armed (1.2.3); its orphan indicators are swept instead."""
    if _message_replied(message_id) or _indicator_newer_than(message_id):
        _sweep_orphan_indicators(chat_id)
        return False
    try:
        parent = os.path.dirname(os.path.abspath(TYPING_PATH))
        os.makedirs(parent, exist_ok=True)
        tmp = f"{TYPING_PATH}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        with open(tmp, "w") as f:
            json.dump({"chat_id": chat_id, "message_id": message_id,
                       "expires": int(time.time()) + seconds}, f)
        os.replace(tmp, TYPING_PATH)
    except Exception:
        pass
    ensure_typing_process()


def typing_watcher():
    """Keep "typing..." alive from inside the listener, resuming on restart.

    TYPING_PATH is the single source of truth (armed by handle_message /
    send-telegram.py, deleted when the reply goes out, expiry as the
    backstop). While it is valid this thread sends sendChatAction every
    3s (Telegram shows typing for ~5s) and makes sure the standalone
    typing_refresher.py backup is running. Because the thread starts
    with every listener child, a restart mid-reply resumes the indicator
    at once. Only ever types in the allowlisted owner's chat; never
    when idle (no file or expired = silent)."""
    last_sent = 0.0
    last_key = None
    while True:
        try:
            _reap_detached()
            _sweep_orphan_indicators()
            info = json.load(open(TYPING_PATH))
            if time.time() >= float(info.get("expires") or 0):
                try: os.unlink(TYPING_PATH)
                except OSError: pass
            elif True:
                chat_id = info.get("chat_id")
                if ALLOWED and str(chat_id) == str(ALLOWED):
                    key = (str(chat_id), str(info.get("message_id")))
                    now = time.time()
                    if key != last_key or now - last_sent >= 3:
                        api("sendChatAction",
                            {"chat_id": chat_id, "action": "typing"},
                            timeout=10)
                        last_sent = now
                        last_key = key
                        ensure_typing_process()
        except Exception:
            pass
        time.sleep(1)


def bridge_secret():
    """QUEUE_SECRET from env, else the mode-600 secrets.local.json beside
    the bridge layout (config.env never carries secrets, so a fresh
    install would otherwise have a dead heartbeat/reclaim path)."""
    secret = os.environ.get("QUEUE_SECRET", "")
    if secret:
        return secret
    here = os.path.dirname(os.path.abspath(__file__))
    for path in (os.environ.get("BRIDGE_SECRETS_PATH", ""),
                 os.path.join(here, "..", "secrets.local.json"),
                 os.path.join(here, "secrets.local.json")):
        try:
            if path and os.path.exists(path):
                return json.load(open(path)).get("QUEUE_SECRET", "") or ""
        except Exception:
            pass
    return ""



# --- 1.1.1: cancel tombstone, replied sentinel, 30d retention ---
def _state_dir():
    """Canonical bridge state directory (1.9.19, P2-6): the same
    directory send-telegram.py derives — BRIDGE_STATE_DIR wins,
    otherwise the queue directory. Outbox lock, timing log, claimed
    batches and retry counters all live here, so a split QUEUE_PATH /
    REPLIED_PATH layout cannot create two locks or two logs."""
    env = os.environ.get("BRIDGE_STATE_DIR") or ""
    if env:
        return os.path.dirname(os.path.abspath(
            os.path.join(env, "queue.jsonl")))
    return os.path.dirname(os.path.abspath(QUEUE_PATH))
def _cancel_tombstone_path():
    return os.path.join(_state_dir(),"cancel-tombstone.json")
def cancel_before_message_id():
    try: return int(json.load(open(_cancel_tombstone_path())).get("cancel_before_message_id") or 0)
    except Exception: return 0
def cancel_before_ts():
    try: return float(json.load(open(_cancel_tombstone_path())).get("ts") or 0)
    except Exception: return 0
def set_cancel_before_message_id(value):
    try: value=int(value or 0)
    except Exception: value=0
    cur=cancel_before_message_id(); nxt=max(cur,value)
    if nxt>cur:
        try:
            os.makedirs(_state_dir(),exist_ok=True)
            tmp=_cancel_tombstone_path()+".tmp"
            with open(tmp,"w") as f: json.dump({"cancel_before_message_id":nxt,"ts":int(time.time())},f)
            os.replace(tmp,_cancel_tombstone_path())
        except Exception: pass
    return nxt
def _read_replied(path):
    """(dict key->ts, compacted_through). Sentinel record
    {"for":"__compacted_through__","through":N} means every numeric
    message id <= N already has a final reply/cancel record."""
    replied={}; through=0
    try:
        for line in open(path):
            if not line.strip(): continue
            rec=_loads(line); key=str(rec.get("for"))
            if key=="__compacted_through__":
                try: through=max(through,int(rec.get("through") or 0))
                except Exception: pass
                continue
            if key=="__compacted_ranges__":
                for lo,hi in rec.get("ranges") or []:
                    for i in range(int(lo),int(hi)+1): replied[str(i)]=0
                continue
            try:
                ts=float(rec.get("ts") or 0)
            except Exception:
                ts=0
            if rec.get("for") is not None:
                replied[key]=max(replied.get(key,0),ts)
    except Exception: pass
    return replied,through
def _is_replied(key,replied,through):
    # Exact final only (1.5.0): a lone "<id>-file" is NOT a final reply
    # for sweep/archive/unanswered/typing — final text is still owed.
    # Send guard _is_done stays exact too. Superseded partials are
    # handled separately by _is_superseded_file.
    key=str(key)
    if key in replied: return True
    base=key[:-5] if key.endswith("-file") else key
    return base.isdigit() and not key.endswith("-file") and int(base)<=through
def _is_superseded_file(newest,replied,through):
    """<newest>-file sent AND a newer final exists: batch is superseded."""
    try: n=int(newest)
    except Exception: return False
    return (f"{n}-file" in replied and
            (through > n or any(k.isdigit() and int(k) > n for k in replied)))
def cleanup_retention(now=None):
    """30-day retention (1.5.0): never fabricate replied ids. The
    compaction sentinel advances only over a contiguous run of old
    exact ids; non-contiguous old ids stay as explicit records.
    Malformed lines are preserved verbatim. Inbox/dead-letter files
    older than 30d are removed; queue/claimed work never is."""
    now=now or time.time(); cutoff=now-30*86400; removed=0
    qdir=_state_dir()
    for pat in ("processing-*.jsonl","pending-*.json","held-*.jsonl"):
        for path in glob.glob(os.path.join(qdir,pat)):
            try:
                if os.path.getmtime(path)<cutoff:
                    os.unlink(path); removed+=1
                    for _side in (path+".held.json",path+".failed.json",path+".lease"):
                        try: os.unlink(_side)
                        except OSError: pass
            except OSError: pass
    # Prune stale retry counters (1.9.11) under the queue lock, the
    # only lock they are ever written under.
    try:
        with open(QUEUE_PATH+".lock","a+") as _qlock:
            fcntl.flock(_qlock,fcntl.LOCK_EX)
            _att=_read_claim_attempts(qdir)
            _keep={k:v for k,v in _att.items()
                   if float((v or {}).get("ts") or now)>=cutoff}
            if len(_keep)!=len(_att):
                removed+=len(_att)-len(_keep)
                _write_claim_attempts(qdir,_keep)
    except Exception:
        pass
    for base in (INBOX,):
        try:
            for name in os.listdir(base):
                path=os.path.join(base,name)
                try:
                    if os.path.isfile(path) and os.path.getmtime(path)<cutoff:
                        os.unlink(path); removed+=1
                except OSError: pass
        except Exception: pass
    dl=os.path.join(qdir,"dead-letter.jsonl")
    try:
        if os.path.exists(dl) and os.path.getmtime(dl)<cutoff:
            os.unlink(dl); removed+=1
    except OSError: pass
    replied_path=REPLIED_PATH
    try:
        os.makedirs(os.path.dirname(os.path.abspath(replied_path)),exist_ok=True)
        with open(replied_path+".lock","a+") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            records=[]; raw_keep=[]; through=0; old_ranges=[]
            if os.path.exists(replied_path):
                for line in open(replied_path):
                    if not line.strip(): continue
                    rec=_loads(line)
                    if not rec:
                        raw_keep.append(line if line.endswith("\n") else line+"\n"); continue
                    if str(rec.get("for"))=="__compacted_ranges__":
                        for lo,hi in rec.get("ranges") or []:
                            old_ranges.append([int(lo),int(hi)])
                    elif str(rec.get("for"))=="__compacted_through__":
                        try: through=max(through,int(rec.get("through") or 0))
                        except Exception: raw_keep.append(line)
                    elif rec.get("for") is not None: records.append(rec)
                    else: raw_keep.append(line if line.endswith("\n") else line+"\n")
            old_exact=set()
            keep=[]
            for rec in records:
                try: ts=float(rec.get("ts") or 0)
                except Exception: ts=0
                key=str(rec.get("for"))
                if ts and ts<cutoff and key.isdigit():
                    old_exact.add(int(key))
                elif ts and ts<cutoff and key.endswith("-file"):
                    removed+=1  # partial marker, not a final: safe to drop old
                else: keep.append(rec)
            # 1.9.24: old numeric replied rows compact into exact
            # ranges (e.g. [[2,3],[5,5]]): gaps stay un-replied, so
            # exactly-once is preserved without contiguity from id 1.
            ranges=[]
            for mid in sorted(old_exact):
                if ranges and mid==ranges[-1][1]+1: ranges[-1][1]=mid
                else: ranges.append([mid,mid])
            removed+=len(old_exact)
            old_exact=set()
            all_ranges=sorted(old_ranges+ranges)
            merged=[]
            for lo,hi in all_ranges:
                if merged and lo<=merged[-1][1]+1: merged[-1][1]=max(merged[-1][1],hi)
                else: merged.append([lo,hi])
            ranges=merged
            keep.sort(key=lambda r: (0,int(r["for"])) if str(r.get("for")).isdigit() else (1,str(r.get("for"))))
            tmp=replied_path+".tmp"
            with open(tmp,"w") as f:
                if through: f.write(json.dumps({"for":"__compacted_through__","through":through,"ts":int(now)})+"\n")
                if ranges: f.write(json.dumps({"for":"__compacted_ranges__","ranges":ranges,"ts":int(now)})+"\n")
                for rec in keep: f.write(json.dumps(rec,ensure_ascii=False)+"\n")
                for line in raw_keep: f.write(line)
                f.flush(); os.fsync(f.fileno())
            os.replace(tmp,replied_path)
            attempts=os.path.join(_state_dir(),"send-attempts.jsonl")
            if os.path.exists(attempts):
                kept=[]
                for line in open(attempts):
                    if not line.strip(): continue
                    rec=_loads(line)
                    if not rec:
                        kept.append(line if line.endswith("\n") else line+"\n"); continue
                    key=str(rec.get("for"))
                    base=key[:-5] if key.endswith("-file") else key
                    try: ts=float(rec.get("ts") or 0)
                    except Exception: ts=0
                    if ts and ts<cutoff and base.isdigit() and not key.endswith("-file"):
                        removed+=1
                    else: kept.append(json.dumps(rec,ensure_ascii=False)+"\n")
                tmp=attempts+".tmp"
                with open(tmp,"w") as f: f.writelines(kept)
                os.replace(tmp,attempts)
    except Exception as e:
        log(f"retention cleanup failed: {e}")
    return removed

def _unanswered_snapshot():
    """(count, max_id) of locally held owner work with no final reply.

    1.9.28: claimed batches AND the queued-but-unclaimed local queue
    batch, with the same predicate for both (replied / superseded /
    terminal attempt / cancelled-before). Reported in every heartbeat
    so the Worker watchdog can wake the model if the environment
    freezes after a batch was claimed -- or merely queued -- but
    before its reply landed. The queue file is one batch: the hook
    claims it whole. Callback batches report max 0: their bot
    message_id must not let an older /cancel generation suppress a
    fresh press (1.7.0).
    """
    state_dir = _state_dir()
    replied, through = _read_replied(REPLIED_PATH)
    terminal = _terminal_attempt_ids(state_dir)
    tomb = cancel_before_message_id()
    count = 0
    best = 0

    def _consider(items):
        nonlocal count, best
        newest = _batch_key(items)
        if newest is None:
            return
        if _is_replied(newest, replied, through):
            return
        if _is_superseded_file(newest, replied, through):
            return
        if newest in terminal:
            return
        if newest.isdigit() and int(newest) < tomb:
            return
        count += 1
        if newest.isdigit():
            best = max(best, int(newest))

    for path in glob.glob(os.path.join(state_dir, "claimed-*.jsonl")):
        try:
            _consider([_loads(line) for line in open(path) if line.strip()])
        except Exception:
            continue
    try:
        # Short shared-lock read; the heartbeat POST itself stays
        # outside every queue lock.
        with open(QUEUE_PATH + ".lock", "a+") as _qlock:
            fcntl.flock(_qlock, fcntl.LOCK_SH)
            try:
                _items = _read_jsonl_items(QUEUE_PATH)
            finally:
                fcntl.flock(_qlock, fcntl.LOCK_UN)
        _consider(_items)
    except Exception:
        pass
    return count, best


def unanswered_claimed_count():
    """Unanswered locally held batches (claimed + queued), see
    _unanswered_snapshot. Name kept: the Worker field is unchanged."""
    return _unanswered_snapshot()[0]


def unanswered_claimed_max_id():
    """Newest message_id among unanswered locally held batches (0 if
    none). Binds Worker cancel generation: newer work is not
    cancelled by an older /cancel."""
    return _unanswered_snapshot()[1]


def _post_heartbeat_now(timeout=3):
    """One heartbeat with the current snapshot, serialized under
    HEARTBEAT_LOCK so a stale snapshot can never overwrite a fresher
    one on the Worker. Errors never propagate: a failed immediate
    heartbeat after enqueue leaves the offset unsaved, so Telegram
    redelivers through the webhook path."""
    bridge = os.environ.get("BRIDGE_URL", "").rstrip("/")
    secret = bridge_secret()
    if not bridge or not secret:
        return
    with HEARTBEAT_LOCK:
        count, best = _unanswered_snapshot()
        body = json.dumps({
            "unanswered_claimed": count,
            "unanswered_claimed_max_id": best,
            "cancel_before_message_id": cancel_before_message_id(),
        }).encode()
        try:
            req = urllib.request.Request(
                bridge + "/heartbeat", data=body, method="POST",
                headers={"Authorization": f"Bearer {secret}",
                         "Content-Type": "application/json",
                         "User-Agent": "Mozilla/5.0"})
            urllib.request.urlopen(req, timeout=timeout).read()
        except Exception:
            pass


def heartbeat_watcher():
    """Prove to the bridge Worker that Muse is awake, from the listener
    itself every 10s. Do NOT rely only on a periodic hook/cron heartbeat:
    if that polling pauses >60s during a long agent turn, the Worker's
    watchdog wrongly re-arms the webhook mid-conversation and status
    messages claim Muse was asleep while she was talking. Listener
    alive = awake. No BRIDGE_URL/QUEUE_SECRET = heartbeat disabled."""
    bridge = os.environ.get("BRIDGE_URL", "").rstrip("/")
    if not bridge or not bridge_secret():
        return
    while True:
        try:
            # Only a healthy poller proves "awake". If getUpdates has not
            # succeeded for 45s (stuck conflict, dead network), stop
            # heartbeating so the bridge watchdog (SLEEP_AFTER=35s) can
            # arm the webhook and the sleep path takes over instead of
            # messages vanishing into a queue nobody wakes for. The 45s
            # gate stays above one 25s long poll, so a healthy idle poll
            # never looks dead.
            if time.time() - LAST_POLL_OK[0] < 45 or time.time() < HANDLING_UNTIL[0]:
                _post_heartbeat_now(timeout=5)
        except Exception:
            pass
        time.sleep(10)


def reclaim_from_webhook():
    """409 conflict: the bridge webhook is armed but this listener is
    running, which means Muse is awake. Take Telegram back: POST
    /webhook-off (pending updates are kept, not dropped) and let polling
    resume. Returns True when the bridge confirmed the webhook is off.
    Without BRIDGE_URL/QUEUE_SECRET there is nothing to reclaim from:
    return False and the caller backs off and retries."""
    bridge = os.environ.get("BRIDGE_URL", "").rstrip("/")
    secret = bridge_secret()
    if not bridge or not secret:
        return False
    try:
        req = urllib.request.Request(
            bridge + "/webhook-off", data=b"", method="POST",
            headers={"Authorization": f"Bearer {secret}",
                     "User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            out = json.loads(resp.read().decode() or "{}")
        return bool(out.get("deleteWebhook"))
    except Exception as e:
        log(f"webhook-off reclaim failed: {e}")
        return False


def _claim_lease_start(path):
    """Claim time for the 15-min lease: explicit .lease sidecar written by
    the hook at claim time, else the epoch in claimed-<epoch>-<sig>.jsonl.
    Never the file mtime / message arrival: mv preserves the queue mtime,
    so an old queued batch would look instantly expired (2026-12-28)."""
    try:
        with open(path + ".lease") as f:
            ts = float(json.load(f).get("claimed_at") or 0)
        if ts > 0:
            return ts
    except Exception:
        pass
    m = re.match(r"claimed-(\d+)-", os.path.basename(path))
    if m:
        return float(m.group(1))
    return None


def _drop_lease(path):
    try:
        os.unlink(path + ".lease")
    except OSError:
        pass



def _terminal_attempt_ids(state_dir):
    """Ids that must NOT count as unanswered/wake-worthy (1.9.24,
    one definition shared with hook heartbeat): sent,
    failed-terminal, cancelled, ambiguous_held (incl. legacy
    ambiguous and expired dispatching; manual resolve-final only,
    waking the model cannot send it), failed at cap 3, and
    definitive resolution. Fresh sending DOES count (if the
    environment sleeps mid-send the watchdog must re-wake), as do
    held_access/rate_limited/failed_retryable/failed<3/
    resolved_not_sent/reserved_expired. The single-claim gate is a
    separate question: hook _gate_open also opens for fresh
    sending so the next batch is not blocked."""
    records = _attempt_records(state_dir)
    # failed counts need every row, not only the last per id
    failed_counts = {}
    try:
        for line in open(os.path.join(state_dir, "send-attempts.jsonl")):
            if line.strip():
                rec = _loads(line)
                if rec.get("state") == "failed":
                    k = str(rec.get("for"))
                    failed_counts[k] = failed_counts.get(k, 0) + 1
    except Exception:
        pass
    out = set()
    for k, rec in records.items():
        eff = _effective_attempt_state(rec)
        if eff in ("sent", "failed-terminal", "cancelled",
                   "ambiguous_held"):
            out.add(k)
        elif eff == "failed" and failed_counts.get(k, 0) >= 3:
            out.add(k)
        elif rec.get("resolution") in ("confirmed-sent", "abandon"):
            out.add(k)
    return out

# --- 1.9.11: worker timeout / lease-gap recovery (observed on one install) ---
# A claimed batch whose worker dies or hard-times-out used to wait for
# the full 900s lease before requeue, leaving a ~5-minute dead gap
# after the 600s execute timeout. Now: an explicit failure marker
# (send-telegram.py worker-failed) or claimed_at+600 (worker_timeout)
# returns the batch to the queue within one 2s claimer cycle, the hook
# re-wakes within its 5s poll, at most MAX_CLAIM_RETRIES requeues
# happen, and after that the batch is held (held-*.jsonl + reason on
# the same status bubble) so later batches are never gated by it.
# The 900s lease remains only as the backstop for unmarked death
# (listener itself down, marker never written): lease_expired.
WORKER_TIMEOUT_SECONDS = 600
MAX_CLAIM_RETRIES = 2
LEASE_SECONDS = 900
_FAILURE_REASONS = ("worker_failed", "worker_timeout", "lease_expired")
_HELD_REASON_FA = {
    "worker_failed": "پردازشگر اعلام کرد نمی‌تواند جواب نهایی بفرستد",
    "worker_timeout": "پردازشگر در مهلت ۶۰۰ ثانیه‌ای جواب نداد",
    "lease_expired": "مهلت ۹۰۰ ثانیه‌ای دسته تمام شد",
}


def _atomic_write_json(path, obj):
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    tmp = f"{path}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _read_jsonl_items(path):
    items = []
    try:
        for line in open(path):
            if line.strip():
                items.append(_loads(line))
    except Exception:
        pass
    return items


def _batch_ids(items):
    return [k for k in (_item_key(i) for i in items) if k is not None]


def _batch_key_sorted(ids):
    def _sort_key(k):
        return (0, int(k), "") if str(k).isdigit() else (1, 0, str(k))
    return ",".join(sorted((str(i) for i in ids), key=_sort_key))


def _failure_marker_path(claimed_path):
    return claimed_path + ".failed.json"


def _read_failure_marker(claimed_path, ids):
    """Validated failure marker for exactly this claimed batch, or
    None. A corrupt marker, a marker for another batch, or an unknown
    reason is ignored (never an immediate requeue); the 600s timeout
    path still applies and the claimer stays alive."""
    try:
        rec = json.load(open(_failure_marker_path(claimed_path)))
    except Exception:
        return None
    if not isinstance(rec, dict):
        return None
    if rec.get("reason") not in _FAILURE_REASONS:
        return None
    if rec.get("claimed_file") != os.path.basename(claimed_path):
        return None
    marker_ids = rec.get("ids")
    if not isinstance(marker_ids, list) or not marker_ids:
        return None
    if _batch_key_sorted(marker_ids) != _batch_key_sorted(ids):
        return None
    return rec


def _claim_attempts_path(state_dir):
    return os.path.join(state_dir, "telegram-claim-attempts.json")


def _read_claim_attempts(state_dir):
    try:
        data = json.load(open(_claim_attempts_path(state_dir)))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _claim_retries(state_dir, ids, items=None):
    """Retry count for this batch (1.9.19, P2-3). The counter used to
    be keyed by the exact sorted id set, so a returned batch merging
    with a newer queued message changed the key and reset retries
    to zero — more than 2 retries with a steady stream of new
    messages. Now the count is the max over: the exact key, any
    recorded batch whose ids are a subset of this one (the returned
    part of a merge), and the _recovery stamps the items themselves
    carry. Merging can never lower it."""
    idset = {str(i) for i in ids}
    best = 0
    for key, rec in _read_claim_attempts(state_dir).items():
        if not isinstance(rec, dict):
            continue
        rec_ids = rec.get("ids")
        if isinstance(rec_ids, list) and rec_ids:
            rec_set = {str(i) for i in rec_ids}
        else:
            rec_set = {k for k in str(key).split(",") if k}
        if rec_set and rec_set <= idset:
            try:
                best = max(best, int(rec.get("retries") or 0))
            except Exception:
                pass
    for item in items or []:
        stamp = item.get("_recovery") if isinstance(item, dict) else None
        if isinstance(stamp, dict):
            try:
                best = max(best, int(stamp.get("retries") or 0))
            except Exception:
                pass
    return best


def _write_claim_attempts(state_dir, attempts):
    _atomic_write_json(_claim_attempts_path(state_dir), attempts)


def _clear_claim_attempts(state_dir, ids):
    """Drop retry counters for a finished batch, including subset
    records left by a merge (1.9.19, P2-3). Caller holds the queue
    lock (the counter is only written under it)."""
    idset = {str(i) for i in ids}
    attempts = _read_claim_attempts(state_dir)
    changed = False
    for key in list(attempts):
        rec = attempts.get(key) or {}
        rec_ids = rec.get("ids") if isinstance(rec, dict) else None
        rec_set = ({str(i) for i in rec_ids}
                   if isinstance(rec_ids, list) and rec_ids
                   else {k for k in str(key).split(",") if k})
        if rec_set and rec_set & idset:
            del attempts[key]
            changed = True
    if changed:
        _write_claim_attempts(state_dir, attempts)


def _attempt_states(state_dir):
    """Latest attempt record per --for (dict, backward compatible
    with _batch_terminal accepting records or plain states)."""
    return _attempt_records(state_dir)


def _batch_terminal(newest, replied, through, attempt_states,
                    now=None):
    """True only when the batch may be archived: exact final reply,
    compaction sentinel, superseded <id>-file, a terminal send
    attempt (sent/failed-terminal/cancelled, incl. resolution
    outcomes), or a cancel tombstone. held_access / rate_limited /
    failed<3 / failed_retryable / fresh sending / ambiguous_held
    are NOT terminal and must never be silently archived."""
    if newest is None:
        return True
    if _is_replied(newest, replied, through):
        return True
    if _is_superseded_file(newest, replied, through):
        return True
    rec = attempt_states.get(str(newest))
    state = rec.get("state") if isinstance(rec, dict) else rec
    if state in ("sent", "failed-terminal", "cancelled"):
        return True
    if str(newest).isdigit() and int(newest) < cancel_before_message_id():
        return True
    return False

def claim_recovery_due(claimed_path, items, now, replied,
                       attempt_rec=None):
    """(due, reason, claimed_at) for one claimed batch. Due on a
    validated failure marker immediately, else at base+600
    (worker_timeout), else at base+900 (lease_expired backstop).
    base is claimed_at (lease sidecar or filename epoch, never
    mtime), raised to a lone <newest>-file send time: the worker was
    provably alive then. No lease and no filename epoch -> not due;
    the claimer stamps a real lease instead of expiring on mtime."""
    ids = _batch_ids(items)
    newest = _batch_key(items)
    claimed_at = _claim_lease_start(claimed_path)
    marker = _read_failure_marker(claimed_path, ids)
    if attempt_rec is not None:
        _eff = _effective_attempt_state(attempt_rec, now)
        if _eff in ("ambiguous_held", "sending"):
            return False, None, claimed_at
        if _eff == "reserved_expired":
            return True, "reserved_expired", claimed_at
        if _eff in ("held_access", "rate_limited",
                    "failed_retryable", "failed"):
            _next = attempt_rec.get("next_retry")
            try:
                _next = float(_next) if _next is not None else \
                    float(attempt_rec.get("ts") or 0) + 5
            except Exception:
                _next = 0
            if now >= _next:
                return True, _eff + "_retry", claimed_at
            return False, None, claimed_at
        if _eff == "resolved_not_sent":
            return True, "resolution_retry", claimed_at
    if marker is not None:
        return True, marker["reason"], claimed_at
    if claimed_at is None:
        return False, None, None
    base = claimed_at
    if newest is not None:
        base = max(base, replied.get(f"{newest}-file", 0))
    if now - base >= LEASE_SECONDS:
        return True, "lease_expired", claimed_at
    if now - base >= WORKER_TIMEOUT_SECONDS:
        return True, "worker_timeout", claimed_at
    return False, None, claimed_at


def held_status_text(reason, retries):
    why = _HELD_REASON_FA.get(reason, reason)
    return (f"⚠️ پاسخ این پیام بعد از {retries + 1} تلاش کامل نشد و "
            f"نگه داشته شد ({why}). پیام‌های بعدی ادامه پیدا می‌کنند؛ "
            "اگر هنوز لازمش داری، دوباره بفرستش.")


def _stop_held_indicators(newest, reason, retries):
    """After a batch is held (outside every lock): stop its typing
    and put the reason on its own status bubble. A newer message's
    typing/status is never touched; a missing/deleted bubble is not
    retried (held is already recorded on disk)."""
    try:
        info = json.load(open(TYPING_PATH))
        mid = info.get("message_id")
        if mid is not None and (str(mid) == str(newest) or (
                str(mid).removesuffix("-file").isdigit()
                and str(newest).isdigit()
                and int(str(mid).removesuffix("-file")) <= int(newest))):
            os.unlink(TYPING_PATH)
    except Exception:
        pass
    # Stamp the held marker atomically BEFORE editing the bubble
    # (1.9.17): the held batch is no longer queued/claimed, so the
    # orphan sweep must measure its 120s grace from held_at, never
    # from the status file's old mtime — otherwise the sweep deletes
    # the held notice almost immediately. The status lock is held
    # only for the read+write and released before the API call,
    # which takes the same lock itself (status -> outbox order and
    # exactly-once are untouched; no network under any lock here).
    info = None
    try:
        ctx = (_locks.status_lock(STATUS_PATH)
               if _locks is not None
               else __import__("contextlib").nullcontext())
        with ctx:
            try:
                cur = json.load(open(STATUS_PATH))
            except Exception:
                return
            if str(cur.get("for_message_id")) != str(newest):
                return  # not this batch's bubble (newer or older)
            if not cur.get("status_message_id"):
                return
            cur = dict(cur)
            cur["held"] = True
            cur["held_at"] = time.time()
            cur["held_reason"] = reason
            cur["held_retries"] = retries
            _atomic_write_json(STATUS_PATH, cur)
            info = cur
    except Exception:
        return
    if info is None:
        return
    try:
        api("editMessageText",
            {"chat_id": info.get("chat_id"),
             "message_id": info["status_message_id"],
             "text": held_status_text(reason, retries)},
            timeout=10)
    except Exception:
        pass


def recover_claim(claimed_path, reason, claimed_at, now,
                  attempt_rec=None):
    """Requeue or hold one due claimed batch. Caller holds the queue
    lock AND the replied lock (non-blocking), so replied/attempts/
    cancel state cannot change between check and move; no network,
    wake or wait happens here. Returns (action, newest, retries)
    with action in requeued/held/terminal/gone."""
    state_dir = _state_dir()
    if not os.path.exists(claimed_path):
        return "gone", None, 0
    items = _read_jsonl_items(claimed_path)
    ids = _batch_ids(items)
    newest = _batch_key(items)
    if newest is None:
        return "gone", None, 0
    replied, through = _read_replied(REPLIED_PATH)
    if _batch_terminal(newest, replied, through,
                       _attempt_states(state_dir)):
        return "terminal", newest, _claim_retries(state_dir, ids, items)
    if attempt_rec is None:
        attempt_rec = _attempt_records(state_dir).get(str(newest))
    _eff = _effective_attempt_state(attempt_rec, now)
    if _eff in ("ambiguous_held", "sending"):
        return "blocked", newest, _claim_retries(state_dir, ids, items)
    if _eff in ("held_access", "rate_limited", "failed_retryable",
                "failed"):
        _next = (attempt_rec or {}).get("next_retry")
        try:
            _next = float(_next) if _next is not None else \
                float((attempt_rec or {}).get("ts") or 0) + 5
        except Exception:
            _next = 0
        if now < _next:
            return "blocked", newest, _claim_retries(state_dir, ids, items)
    # Send-attempt retries (access/rate/pre-dispatch/definite-failed/
    # reserved-expired/resolution) never consume claim retries and
    # never hold the batch permanently; pacing is next_retry.
    _count_retry = reason not in (
        "held_access_retry", "rate_limited_retry",
        "failed_retryable_retry", "failed_retry",
        "reserved_expired", "resolution_retry")
    retries = _claim_retries(state_dir, ids, items)
    if _count_retry and retries >= MAX_CLAIM_RETRIES:
        epoch = int(claimed_at or now)
        held_path = os.path.join(
            state_dir, f"held-{int(now)}-{epoch}-{uuid.uuid4().hex[:8]}.jsonl")
        os.replace(claimed_path, held_path)
        _atomic_write_json(held_path + ".held.json", {
            "ids": ids, "retries": retries, "reason": reason,
            "ts": int(now),
            "claimed_file": os.path.basename(claimed_path)})
        _drop_lease(claimed_path)
        try:
            os.unlink(_failure_marker_path(claimed_path))
        except OSError:
            pass
        _timing_record("held", ids, retry=retries, ts=now)
        log(f"claim held after {retries} retries: newest={newest} "
            f"reason={reason}")
        return "held", newest, retries
    # Requeue ahead of newer queued work (arrival order), deduped by
    # id, with the quiet meta rewound to now-4 so the hook does not
    # re-impose the 4s batching wait, and a _recovery stamp that
    # changes the queue signature so the hook's last_local_sig dedupe
    # cannot eat the legitimate re-wake.
    queued_items = _read_jsonl_items(QUEUE_PATH)
    queued_ids = set(_batch_ids(queued_items))
    for _other in glob.glob(os.path.join(state_dir, "claimed-*.jsonl")):
        if os.path.abspath(_other) != os.path.abspath(claimed_path):
            queued_ids.update(_batch_ids(_read_jsonl_items(_other)))
    recovered = []
    for item in items:
        key = _item_key(item)
        if key is None or key in queued_ids:
            continue
        item = dict(item)
        item["arrived_at"] = now - 4
        item["_recovery"] = {
            "retries": retries + 1 if _count_retry else retries,
            "reason": reason, "ts": int(now)}
        recovered.append(item)
    merged = recovered + queued_items
    parent = os.path.dirname(os.path.abspath(QUEUE_PATH))
    os.makedirs(parent, exist_ok=True)
    tmp = f"{QUEUE_PATH}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    with open(tmp, "w") as f:
        for item in merged:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())
    # Crash-atomic: move claimed aside first; a crash after the queue
    # write leaves a .recovering file reconciled by dedupe, never the
    # same ids live in both queue and claimed.
    recovering = claimed_path + f".recovering-{uuid.uuid4().hex[:8]}"
    try:
        os.replace(claimed_path, recovering)
    except OSError:
        recovering = claimed_path
    os.replace(tmp, QUEUE_PATH)
    if not _count_retry and attempt_rec:
        # Superseding record paces the next recovery check so a fresh
        # claim cannot requeue again before the worker writes.
        try:
            with open(os.path.join(state_dir, "send-attempts.jsonl"), "a") as f:
                f.write(json.dumps({
                    "for": newest, "ts": now,
                    "state": attempt_rec.get("state"),
                    "attempt_id": attempt_rec.get("attempt_id"),
                    "phase": "requeued", "next_retry": now + 120,
                }, ensure_ascii=False) + "\n")
                f.flush(); os.fsync(f.fileno())
        except Exception:
            pass
    if _count_retry:
        attempts = _read_claim_attempts(state_dir)
        attempts[_batch_key_sorted(ids)] = {
            "retries": retries + 1, "reason": reason, "ts": int(now),
            "ids": ids}
        _write_claim_attempts(state_dir, attempts)
    try:
        os.unlink(recovering)
    except OSError:
        pass
    _drop_lease(claimed_path)
    try:
        os.unlink(_failure_marker_path(claimed_path))
    except OSError:
        pass
    _new_retries = retries + 1 if _count_retry else retries
    _timing_record("requeue", ids, retry=_new_retries, ts=now)
    log(f"claim requeued: newest={newest} reason={reason} "
        f"retries={_new_retries}")
    return "requeued", newest, _new_retries


def cancel_local_work(tombstone=None):
    """Cancel queued/claimed ids below tombstone under the queue lock.
    Malformed/id-less and newer lines are preserved verbatim; indicators
    of preserved newer work survive, only the cancelled indicator's
    status bubble is deleted."""
    if tombstone: set_cancel_before_message_id(tombstone)
    tombstone=cancel_before_message_id()
    if not tombstone:
        return []
    qdir=os.path.dirname(os.path.abspath(QUEUE_PATH)); ids=[]
    os.makedirs(qdir,exist_ok=True)
    with open(QUEUE_PATH+".lock","a+") as _qlock:
        fcntl.flock(_qlock,fcntl.LOCK_EX)
        for path in [QUEUE_PATH]+glob.glob(os.path.join(qdir,"claimed-*.jsonl"))+glob.glob(os.path.join(qdir,"held-*.jsonl")):
            if not os.path.exists(path): continue
            keep=[]; cancelled=[]
            try:
                lines=open(path).readlines()
            except Exception:
                continue
            for line in lines:
                if not line.strip(): continue
                rec=_loads(line); mid=rec.get("message_id"); key=_item_key(rec)
                try: mid_int=int(mid) if mid is not None else None
                except Exception: mid_int=None
                _arr=float(rec.get("arrived_at") or rec.get("ts") or 0)
                _tomb_ts=cancel_before_ts()
                if (rec.get("kind") in ("callback","reaction")
                        and (not _arr or not _tomb_ts or _arr<=_tomb_ts)) or (mid_int is not None and rec.get("kind") not in ("callback","reaction") and mid_int<tombstone):
                    if key is not None: ids.append(key)
                    cancelled.append(line)
                else: keep.append(line)
            if cancelled:
                arch=os.path.join(qdir,f"processing-cancelled-{int(time.time())}-{uuid.uuid4().hex[:6]}-{os.path.basename(path)}")
                with open(arch,"w") as f: f.writelines(cancelled)
            if keep:
                tmp=path+".tmp"
                with open(tmp,"w") as f: f.writelines(keep); f.flush(); os.fsync(f.fileno())
                os.replace(tmp,path)
            elif cancelled:
                _drop_lease(path)
                for _side in (_failure_marker_path(path), path+".held.json"):
                    try: os.unlink(_side)
                    except OSError: pass
                try: os.unlink(path)
                except OSError: pass
        if ids:
            _att=_read_claim_attempts(qdir)
            _changed=False
            for _k in list(_att):
                if set(str(_k).split(",")) & set(ids):
                    del _att[_k]; _changed=True
            if _changed: _write_claim_attempts(qdir,_att)
    if ids:
        _timing_record("cancelled", ids)
        os.makedirs(os.path.dirname(os.path.abspath(REPLIED_PATH)),exist_ok=True)
        with open(REPLIED_PATH+".lock","a+") as _lock:
            fcntl.flock(_lock,fcntl.LOCK_EX)
            with open(REPLIED_PATH,"a") as f:
                for mid in ids: f.write(json.dumps({"for":mid,"ts":int(time.time()),"cancelled":True})+"\n")
                f.flush(); os.fsync(f.fileno())
        # Indicators: delete only if they belong to a cancelled id and
        # no newer preserved indicator exists.
        cancelled_set=set(ids)
        for path,key in ((TYPING_PATH,"message_id"),(STATUS_PATH,"for_message_id")):
            try: info=json.load(open(path))
            except Exception: continue
            mid=info.get(key)
            if mid is None or str(mid) not in cancelled_set:
                continue
            if path==STATUS_PATH and info.get("status_message_id"):
                _out=_delete_message_tracked(
                    info.get("chat_id"), info["status_message_id"],
                    for_id=mid)
                if not _out.get("ok"):
                    continue
            try: os.unlink(path)
            except OSError: pass
    return ids

def check_cancel_requested(health=None):
    """Sleep /cancel: tombstone is required; ack only the generation
    actually applied. Cancel without tombstone never wipes all work."""
    try:
        health=health or {}
        tomb=health.get("cancel_before_message_id")
        gen=health.get("cancel_generation") or tomb
        flagged=health.get("cancel_requested")
        if flagged is None or (flagged and not tomb):
            h=_bridge_req("/health",timeout=5)
            flagged=h.get("cancel_requested"); tomb=h.get("cancel_before_message_id")
            gen=h.get("cancel_generation") or tomb
        if flagged:
            if not tomb:
                log("sleep cancel without tombstone ignored (not acked)")
                return False
            set_cancel_before_message_id(tomb)
            ids=cancel_local_work(tomb)
            _bridge_req("/cancel-ack","POST",{"cancel_generation":int(gen or tomb)},timeout=10)
            log(f"sleep cancel applied locally: {len(ids)} message(s)")
            return True
    except Exception as e:
        log(f"cancel check failed: {e}")
    return False

def _claimer_cycle(now=None):
    """One archive/recover pass over claimed batches (see
    queue_claimer). Split out so dry tests can drive exact times."""
    now = time.time() if now is None else now
    state_dir = _state_dir()
    try:
        _sweep_delete_pending(now=now)
    except Exception:
        pass
    for lease in glob.glob(os.path.join(state_dir, "claimed-*.jsonl.lease")):
        if not os.path.exists(lease[:-6]):
            _drop_lease(lease[:-6])
    held_events = []
    for path in sorted(glob.glob(os.path.join(state_dir, "claimed-*.jsonl"))):
        items = _read_jsonl_items(path)
        ids = _batch_ids(items)
        newest = _batch_key(items) if ids else None
        if newest is None:
            continue
        replied, through = _read_replied(REPLIED_PATH)
        _attempts = _attempt_states(state_dir)
        terminal = _batch_terminal(newest, replied, through,
                                   _attempts, now=now)
        due, reason, claimed_at = (False, None, None)
        if not terminal:
            due, reason, claimed_at = claim_recovery_due(
                path, items, now, replied,
                attempt_rec=_attempts.get(str(newest)))
            if claimed_at is None and not due:
                try:
                    _atomic_write_json(path + ".lease", {
                        "claimed_at": int(now), "lease_secs": LEASE_SECONDS})
                except Exception:
                    pass
                continue
        if not terminal and not due:
            continue
        with open(QUEUE_PATH + ".lock", "a+") as _qlock:
            fcntl.flock(_qlock, fcntl.LOCK_EX)
            if not os.path.exists(path):
                continue
            with open(REPLIED_PATH + ".lock", "a+") as _rlock:
                try:
                    fcntl.flock(_rlock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    continue
                items = _read_jsonl_items(path)
                ids = _batch_ids(items)
                newest = _batch_key(items) if ids else None
                if newest is None:
                    continue
                replied, through = _read_replied(REPLIED_PATH)
                _attempts = _attempt_states(state_dir)
                if _batch_terminal(newest, replied, through,
                                   _attempts, now=now):
                    _drop_lease(path)
                    try:
                        os.unlink(_failure_marker_path(path))
                    except OSError:
                        pass
                    _clear_claim_attempts(state_dir, ids)
                    os.replace(path, os.path.join(
                        state_dir,
                        f"processing-{int(now)}-{os.path.basename(path)[8:]}"))
                    continue
                due, reason, claimed_at = claim_recovery_due(
                    path, items, now, replied,
                    attempt_rec=_attempts.get(str(newest)))
                if not due:
                    continue
                action, newest, retries = recover_claim(
                    path, reason, claimed_at, now,
                    attempt_rec=_attempts.get(str(newest)))
                if action == "held":
                    held_events.append((newest, reason, retries))
    for newest, reason, retries in held_events:
        _stop_held_indicators(newest, reason, retries)
    return held_events


def queue_claimer():
    """Archive/recover claimed batches every 2s (the hook claims the
    queue itself when it wakes an agent). A claimed batch whose newest
    message is terminal (exact reply / superseded partial / locked
    send attempt / cancelled) is archived as processing-*.jsonl and
    its failure marker + retry counter are cleared. An unanswered
    batch is recovered fast (1.9.11): validated failure marker or
    claimed_at+600 requeues it for a hook re-wake within seconds, at
    most MAX_CLAIM_RETRIES times, then it is held with the reason on
    its status bubble; the 900s lease is only the unmarked-death
    backstop. Every move happens under the queue lock with the
    replied lock taken non-blocking inside it (fixed lock order
    queue -> replied; a busy replied lock means a final send is in
    flight, so recovery defers one cycle instead of racing it).
    Held-bubble edits run after both locks are released."""
    _last_cleanup = [0.0]
    while True:
        if time.time() - _last_cleanup[0] >= 3600:
            _last_cleanup[0] = time.time()
            cleanup_retention()
        try:
            _claimer_cycle()
        except Exception:
            pass
        time.sleep(2)


BUTTONS = json.dumps({"keyboard":[[{"text":"🏓 پینگ"},{"text":"📊 وضعیت"}],[{"text":"🪙 مصرف توکن ها"},{"text":"🛑 لغو"}]],"resize_keyboard":True,"is_persistent":True}, ensure_ascii=False)
STATUS_CANCEL_MARKUP = json.dumps({"inline_keyboard":[[{"text":"🛑 لغو","callback_data":"__cancel__"}]]}, ensure_ascii=False)  # glass cancel under status (1.9.2); inline only, never reply keyboard, so deleting status cannot drop 2x2
BUTTON_CMDS = {"🏓 پینگ":"/ping","📊 وضعیت":"/status","🪙 مصرف توکن ها":"/tokens","🪙 توکن‌ها":"/tokens","🛑 لغو":"/cancel"}

_MONTHS_FA={"Jan":"ژانویه","Feb":"فوریه","Mar":"مارس","Apr":"آوریل","May":"مه","Jun":"ژوئن","Jul":"ژوئیه","Aug":"اوت","Sep":"سپتامبر","Oct":"اکتبر","Nov":"نوامبر","Dec":"دسامبر"}
_FA_DIGITS=str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩٫٬٪","01234567890123456789.,%")
def _num(s):
    return float(str(s).translate(_FA_DIGITS).replace(",",""))
def _remaining_billions(value, unit):
    unit=(unit or "").strip().lower()
    if unit in ("亿",): return value/10.0
    if unit in ("十亿","b","billion","billions","میلیارد"): return value
    if unit in ("百万","m","million","millions","میلیون"): return value/1000.0
    if unit in ("千","k","thousand","thousands","هزار"): return value/1000000.0
    return value/1000000000.0
def parse_usage_text(text):
    """Parse subscription-status output in English, Chinese or Persian.

    Line-aware (independent-review fixtures): an Additional/extra line before the
    Weekly line must not be mistaken for weekly (its "usage" word
    matched the old bare-Usage alternative); a fullwidth colon in
    the Chinese weekly line must not be swallowed by [^:] (it
    captured the last digit of 40% as 0%); and a tokens-remaining
    figure on its own line after the Additional line must still be
    read (the old parser only looked at the Additional line)."""
    raw=text or ""
    norm=raw.translate(_FA_DIGITS)
    snap={"ts":int(time.time())}
    lines=norm.splitlines()
    extra_re=r"additional|extra|额外|اضافه|اعتبار"
    for line in lines:
        if re.search(extra_re,line,re.I): continue
        if re.search(r"daily|روزانه|每日|每天",line,re.I) and not re.search(r"weekly|هفتگی|每周",line,re.I): continue
        m=re.search(r"(?:weekly(?: usage)?|مصرف هفتگی|每周[^:：\n]*?|usage)\s*[:：]?\s*(\d+(?:\.\d+)?)\s*%",line,re.I)
        if m:
            snap["weekly_used_pct"]=float(m.group(1)); break
    m=re.search(r"resets\s+(\w{3})\s+(\d+)\s+at\s+([0-9:]+\s*[AP]M)\s*(\S+)?",norm,re.I)
    if m:
        snap["reset_text"]=f"{m.group(2)} {_MONTHS_FA.get(m.group(1).title(),m.group(1))} ساعت {m.group(3)}" + (f" {m.group(4)}" if m.group(4) else "")
    else:
        m=re.search(r"(?:بازنشانی|ریست)[^:\n]*[:：]\s*([^\n]+)",raw)
        if m: snap["reset_text"]=m.group(1).strip()
    # Extra-usage segment: the Additional/extra line plus following
    # lines that carry the remaining-tokens figure, so weekly % is
    # never mistaken for extra % and a separate remaining line counts.
    seg=""
    for i,line in enumerate(lines):
        if re.search(extra_re,line,re.I):
            seg=line
            for nxt in lines[i+1:i+6]:
                if re.search(r"remaining|left|tokens?|剩余|词元|مانده|باقی|توکن",nxt,re.I) and not re.search(r"weekly|每周|هفتگی",nxt,re.I):
                    seg+="\n"+nxt
            break
    if not seg:
        m=re.search(r"[^\n]*(?:已使用|tokens?\s+(?:left|remaining)|توکن[^\n]*(?:مانده|باقی))[^\n]*",norm,re.I)
        seg=m.group(0) if m else ""
    if seg:
        pm=re.search(r"(\d+(?:\.\d+)?)\s*%\s*(?:used|已使用|استفاده|مصرف)?|(?:used|已使用|استفاده(?: شده)?|مصرف(?: شده)?)\s*[:：]?\s*(\d+(?:\.\d+)?)\s*%",seg,re.I)
        if pm: snap["extra_used_pct"]=float(pm.group(1) or pm.group(2))
        rm=re.search(r"(?:剩余|remaining|left|مانده|باقی(?: مانده)?)\s*[:：]?\s*([\d,]+(?:\.\d+)?)\s*(十亿|亿|百万|千|billion|billions|million|millions|thousand|thousands|میلیارد|میلیون|هزار|B|M|K)?",seg,re.I)
        if not rm:
            rm=re.search(r"([\d,]+(?:\.\d+)?)\s*(十亿|亿|百万|千|billion|billions|million|millions|thousand|thousands|میلیارد|میلیون|هزار|B|M|K)?\s*(?:个)?\s*(?:tokens?|词元|توکن)?\s*(?:left|remaining|مانده|باقی(?: مانده)?)",seg,re.I)
        if rm: snap["extra_remaining_billions"]=round(_remaining_billions(_num(rm.group(1)),rm.group(2)),6)
    return snap if "weekly_used_pct" in snap else None

def fetch_usage():
    """Live Muse usage via subscription-status (script only, no model)."""
    try:
        out=subprocess.run(["subscription-status","status"],capture_output=True,text=True,timeout=15)
        return parse_usage_text(out.stdout or "")
    except Exception:
        return None

def usage_reply(snap, cached_age_secs=None):
    lines=["🪙 مصرف میوز"]
    if snap and snap.get("weekly_used_pct") is not None:
        used=snap["weekly_used_pct"]; used=int(used) if used==int(used) else used
        lines.append(f"مصرف هفتگی رایگان: {used}٪ (مانده: {100-used}٪)")
    if snap and snap.get("reset_text"):
        lines.append(f"بازنشانی سقف هفتگی: {snap['reset_text']}")
    if snap and snap.get("extra_used_pct") is not None:
        eu=snap["extra_used_pct"]; eu=int(eu) if eu==int(eu) else eu
        rem=snap.get("extra_remaining_billions")
        rem_text=f"، {rem:g} میلیارد توکن مانده" if rem is not None else ""
        lines.append(f"مصرف اضافه: {eu}٪ استفاده شده{rem_text}")
    if cached_age_secs is None:
        lines.append("زنده خوانده شد؛ مدل بیدار نشد.")
    else:
        mins=max(0,int(cached_age_secs//60))
        lines.append(f"خوابم؛ این آخرین مقدار ذخیره‌شده است ({mins} دقیقه پیش). مدل بیدار نشد.")
    return "\n".join(lines)

def push_usage_cache(snap):
    try:
        _bridge_req("/usage-cache","POST",snap,timeout=10)
        return True
    except Exception:
        return False

_USAGE_LOCK=threading.Lock(); _USAGE_WAITERS={}; _USAGE_RUNNING=[False]
_USAGE_INFLIGHT=[None]  # [event, result] holder of the in-flight fetch
def fetch_usage_singleflight():
    """Coalesce concurrent fetches (button press AND the 5-min watcher
    share this one path): waiters share the in-flight result instead of
    queueing a second subscription-status run. A waiter that times out
    gets None, never the previous fetch's stale snapshot (1.5.4)."""
    with _USAGE_LOCK:
        holder=_USAGE_INFLIGHT[0]
        if holder is None:
            holder=[threading.Event(), None]; _USAGE_INFLIGHT[0]=holder
            owner=True
        else:
            owner=False
    if not owner:
        if not holder[0].wait(timeout=20):
            return None  # timed out: no stale snapshot
        return holder[1]
    try:
        snap=fetch_usage()
        if snap: push_usage_cache(snap)
        holder[1]=snap
        return snap
    finally:
        with _USAGE_LOCK:
            if _USAGE_INFLIGHT[0] is holder: _USAGE_INFLIGHT[0]=None
        holder[0].set()
def request_tokens_reply(chat):
    """Async /tokens: never block the poll loop on subscription-status.
    Presses during one fetch coalesce to one reply per chat."""
    with _USAGE_LOCK:
        _USAGE_WAITERS[chat]=_USAGE_WAITERS.get(chat,0)+1
        if _USAGE_RUNNING[0]: return
        _USAGE_RUNNING[0]=True
    def run():
        try:
            snap=fetch_usage_singleflight()
            reply=usage_reply(snap) if snap else "🪙 مصرف میوز\nالان نتوانستم مقدار مصرف را بخوانم؛ مدل بیدار نشد."
            with _USAGE_LOCK:
                chats=list(_USAGE_WAITERS); _USAGE_WAITERS.clear(); _USAGE_RUNNING[0]=False
            for c in chats:
                try: api("sendMessage",{"chat_id":c,"text":reply,"reply_markup":BUTTONS},timeout=15)
                except Exception as e: log(f"tokens reply failed: {e}")
        except Exception as e:
            with _USAGE_LOCK: _USAGE_WAITERS.clear(); _USAGE_RUNNING[0]=False
            log(f"tokens fetch failed: {e}")
    threading.Thread(target=run,daemon=True).start()
def usage_watcher():
    """Push usage snapshot to Worker every 5 min for sleep-mode button."""
    while True:
        try: fetch_usage_singleflight()
        except Exception: pass
        time.sleep(300)


def _seconds_text(value):
    return "نامشخص" if value is None else f"{int(value)} ثانیه"

def _bridge_snapshot():
    snap = {}
    for path, key in (("/health", "health"), ("/webhook-info", "webhook")):
        try:
            snap[key] = _bridge_req(path, timeout=5)
        except Exception:
            snap[key] = {}
    return snap

def _command_begin(update_id):
    """Two-phase local command dedupe (1.9.24): begin records
    in_progress with a 120s lease; only _command_done makes it
    permanent. A crash between begin and execution replays the
    command instead of losing it (cancel is idempotent)."""
    if update_id is None: return False
    path=os.path.join(_state_dir(),"command-updates.jsonl")
    try:
        os.makedirs(_state_dir(),exist_ok=True)
        with open(path+".lock","a+") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            seen=set(); rows=[]
            if os.path.exists(path):
                for line in open(path):
                    rec=_loads(line)
                    if rec.get("update_id") is not None and float(rec.get("ts") or 0)>time.time()-7*86400:
                        rows.append(rec)
                        if rec.get("state")=="done" or float(rec.get("ts") or 0)>time.time()-120:
                            seen.add(int(rec["update_id"]))
            if int(update_id) in seen: return True
            rows=[r for r in rows if int(r.get("update_id") or -1)!=int(update_id)]
            rows.append({"update_id":int(update_id),"ts":int(time.time()),"state":"in_progress"})
            tmp=path+".tmp"
            with open(tmp,"w") as f:
                for r in rows: f.write(json.dumps(r)+"\n")
            os.replace(tmp,path)
            return False
    except Exception:
        return False

_ACK_POOLS=[
    (("قربونت","قربان","عزیزم","دوستت دارم","عاشق","❤️","♥"),("❤️","🥰","😍","💘","😘")),
    (("😂","🤣","خنده","خندید","😁"),("🤣","😁","🤪","😘")),
    (("خسته","درد","غم","ناراحت","گریه","تنها","حالم بد","😢","😭"),("🤗","🙏","😢","❤️")),
    (("عصبانی","حرص","کلافه","😡"),("🙈","🤨","🤗","😨")),
    (("ممنون","مرسی","تشکر","دستت درد نکنه"),("🙏","❤️","👌","🫡")),
    (("سلام","صبح بخیر","شب بخیر","چطوری","خوبی"),("🤗","😁","🫡","❤️")),
    (("فیکس","کد","ریپو","باگ","تست","پیاده","چک کن","انجام بده","پل"),("👨‍💻","✍","🫡","👌","⚡")),
    (("؟","?","چرا","چطور","چیه","کی ","کجا"),("🤔","👀","🤨","✍")),
]
_ACK_DEFAULT=("👀","👌","🫡","✍","🤗")
_ACK_VOICE=("👀","✍","🫡","🤗")
_ACK_MEDIA=("👀","🤩","👌","✍")
def _last_ack_emoji():
    try:
        rows=[_loads(l) for l in open(os.path.join(_state_dir(),"ack-reactions.jsonl")) if l.strip()]
        for r in reversed(rows):
            if r.get("emoji"): return str(r["emoji"])
    except Exception:
        pass
    return None
def _reaction_choice(text="",attachment=None,message_id=0,avoid=None):
    """Content-aware varied receipt (1.9.1): category pool by
    text/caption/attachment, rotated by message_id, never the same
    as the previous ack when the pool offers an alternative. Only
    Telegram-allowed reaction emojis are used."""
    t=str(text or "")
    pool=None
    for words,candidates in _ACK_POOLS:
        if any(w in t for w in words):
            pool=candidates; break
    if pool is None:
        pool=_ACK_VOICE if attachment in ("voice","audio") else _ACK_MEDIA if attachment else _ACK_DEFAULT
    try: start=int(message_id or 0)%len(pool)
    except Exception: start=0
    avoid=avoid if avoid is not None else _last_ack_emoji()
    for i in range(len(pool)):
        cand=pool[(start+i)%len(pool)]
        if cand!=avoid:
            return cand
    return pool[start]

def _ack_reaction(chat_id, message_id, emoji, phase="initial"):
    """Receipt reaction (1.9.1): content-aware varied awake ack, is_big=false.

    Dedupe is independent of queue/replied state and the mark is
    fsynced BEFORE the Telegram call: a redelivery or an API failure
    never retries (at-most-once receipt, never a reaction storm).
    Key includes emoji, so drain 👀 can replace sleep 😴 exactly once;
    each burst message has its own message_id and gets its own ack.
    Nothing removes it on reply/cancel (model react may overwrite)."""
    try:
        chat_id=int(chat_id); message_id=int(message_id)
    except Exception:
        return False
    if emoji not in ("👀","😴","🌚","🥱","❤️","🥰","😍","💘","😘","🤣","😁","🤪","🤗","🙏","😢","🙈","🤨","😨","👌","🫡","👨‍💻","✍","⚡","🤔","🤩"):
        return False
    key=f"{chat_id}:{message_id}:{phase}:{emoji}"
    path=os.path.join(_state_dir(),"ack-reactions.jsonl")
    try:
        os.makedirs(_state_dir(),exist_ok=True)
        with open(path+".lock","a+") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            rows=[]; seen=set(); cutoff=time.time()-30*86400
            try:
                for line in open(path):
                    rec=_loads(line)
                    if rec.get("key") and float(rec.get("ts") or 0)>cutoff:
                        rows.append(rec); seen.add(str(rec["key"]))
            except Exception:
                pass
            if key in seen:
                return False
            rows.append({"key":key,"chat_id":chat_id,
                         "message_id":message_id,"emoji":emoji,
                         "ts":int(time.time())})
            tmp=path+".tmp"
            with open(tmp,"w") as f:
                for r in rows:
                    f.write(json.dumps(r,ensure_ascii=False)+"\n")
                f.flush(); os.fsync(f.fileno())
            os.replace(tmp,path)
    except Exception as e:
        log(f"ack reaction mark failed for {message_id}: {e}")
        return False
    try:
        out=api("setMessageReaction",
                {"chat_id":chat_id,"message_id":message_id,
                 "reaction":json.dumps([{"type":"emoji","emoji":emoji}],
                                       ensure_ascii=False),
                 "is_big":"false"},timeout=10)
        if not out.get("ok"):
            log(f"ack reaction {emoji} rejected for {message_id}: "
                f"{str(out.get('description') or '')[:120]}")
    except Exception as e:
        log(f"ack reaction {emoji} failed for {message_id}: {e}; no retry")
    return True

def _command_done(update_id):
    if update_id is None: return
    path=os.path.join(_state_dir(),"command-updates.jsonl")
    try:
        with open(path+".lock","a+") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            rows=[]
            if os.path.exists(path):
                for line in open(path):
                    rec=_loads(line)
                    if rec.get("update_id") is not None and int(rec["update_id"])!=int(update_id):
                        rows.append(rec)
            rows.append({"update_id":int(update_id),"ts":int(time.time()),"state":"done"})
            tmp=path+".tmp"
            with open(tmp,"w") as f:
                for r in rows: f.write(json.dumps(r)+"\n")
                f.flush(); os.fsync(f.fileno())
            os.replace(tmp,path)
    except Exception:
        pass

def handle_command(msg, update_id=None):
    _uid = update_id if update_id is not None else msg.get("_update_id")
    # Peek: is it a local command at all? Inner decides; two-phase
    # only wraps real commands via _command_begin inside.
    return _handle_command_inner(msg, update_id)

def _handle_command_inner(msg, update_id=None):
    if _is_forwarded(msg): return False  # forwarded /status is content, not a command (1.7.0)
    raw=(msg.get("text") or "").strip()
    if raw in BUTTON_CMDS:
        text=BUTTON_CMDS[raw]
    else:
        m=re.match(r"^/(ping|status|cancel|tokens)(?:@([A-Za-z0-9_]+))?(?:\s|$)",raw)
        if not m: return False
        bot_user=os.environ.get("BOT_USERNAME","").lstrip("@")
        if m.group(2) and bot_user and m.group(2).lower()!=bot_user.lower(): return False
        text="/"+m.group(1)
    _uid = update_id if update_id is not None else msg.get("_update_id")
    if _command_begin(_uid):
        return True
    try:
        return _execute_command(msg, text)
    finally:
        _command_done(_uid)

def _execute_command(msg, text):
    chat=msg["chat"]["id"]
    if text=="/tokens":
        request_tokens_reply(chat); return True
    elif text in ("/ping","/status"):
        poll_age=int(time.time()-LAST_POLL_OK[0]) if LAST_POLL_OK[0] else None
        snap=_bridge_snapshot(); health=snap.get("health") or {}; webhook=snap.get("webhook") or {}
        heartbeat_age=health.get("last_poll_age_secs")
        if not isinstance(heartbeat_age,(int,float)): heartbeat_age=poll_age
        awake=bool(LAST_POLL_OK[0] and poll_age is not None and poll_age < 45)
        if text=="/ping":
            reply=f"🏓 pong — {'بیدارم' if awake else 'خوابم'} (سن ضربان: {_seconds_text(heartbeat_age)})"
        else:
            qdir=os.path.dirname(os.path.abspath(QUEUE_PATH))
            replied_s,through_s=_read_replied(REPLIED_PATH); tomb_s=cancel_before_message_id()
            def _effective(path):
                n=0
                try:
                    for line in open(path):
                        if not line.strip(): continue
                        rec=_loads(line); key=_item_key(rec)
                        if key is None: continue
                        if key.isdigit() and int(key)<tomb_s: continue
                        if _is_replied(key,replied_s,through_s): continue
                        n+=1
                except Exception: pass
                return n
            with open(QUEUE_PATH+".lock","a+") as _slock:
                fcntl.flock(_slock,fcntl.LOCK_EX)
                queued=_effective(QUEUE_PATH)
                claimed=sum(_effective(path) for path in glob.glob(os.path.join(qdir,"claimed-*.jsonl")))
                held=len(glob.glob(os.path.join(qdir,"held-*.jsonl")))
            try:
                typing=1 if time.time() < float(json.load(open(TYPING_PATH)).get("expires") or 0) else 0
            except Exception:
                typing=0
            pending=health.get("pending")
            pending_text=str(int(pending)) if isinstance(pending,(int,float)) else "نامشخص"
            webhook_text=str(bool(webhook.get("exact"))) if "exact" in webhook else "نامشخص"
            listener_age=max(0,int(time.time()-LISTENER_STARTED_AT))
            reply=("📊 وضعیت پل\n"
                   f"شنونده: {'فعال' if awake else 'خواب'} (از {listener_age} ثانیه پیش)\n"
                   f"صف محلی: {queued} | claimed: {claimed} | held: {held} | تایپینگ: {typing}\n"
                   f"pending ابری: {pending_text} | وب‌هوک مسلح: {webhook_text} | سن ضربان: {_seconds_text(heartbeat_age)}\n"
                   "برای امنیت، فقط پیام‌های همین گفت‌وگو پردازش می‌شوند.")
    else:
        tombstone=set_cancel_before_message_id(msg.get("message_id"))
        try: _bridge_req("/cancel-tombstone","POST",{"cancel_before_message_id":tombstone},timeout=5)
        except Exception: pass
        ids=cancel_local_work(tombstone)
        reply=(f"لغو شد؛ {len(ids)} پیام در صف/انجام کنار گذاشته شد. مدل بیدار نشد." if ids else "چیزی برای لغو نیست. مدل بیدار نشد.")
    try: api("sendMessage",{"chat_id":chat,"text":reply,"reply_markup":BUTTONS},timeout=15)
    except Exception as e: log(f"command reply failed: {e}")
    return True


# --- 1.8.0: reactions (awake event / asleep stored) ---
def _pending_reactions_path():
    return os.path.join(os.path.dirname(os.path.abspath(QUEUE_PATH)), "pending-reactions.jsonl")

def _reaction_emojis(lst):
    out=[]
    for r in lst or []:
        if isinstance(r,dict):
            if r.get("type")=="emoji" and r.get("emoji"): out.append(str(r["emoji"]))
            elif r.get("type")=="custom_emoji": out.append("[custom]")
            elif r.get("type")=="paid": out.append("⭐")
    return out

def _reaction_item(rx, update_id=None):
    """Small reaction event item; reply_for rx-<update_id> exactly-once."""
    chat=rx.get("chat") or {}; user=rx.get("user") or {}
    old=_reaction_emojis(rx.get("old_reaction")); new=_reaction_emojis(rx.get("new_reaction"))
    mid=rx.get("message_id")
    if new and not old: desc=" ".join(new)
    elif old and not new: desc="برداشته شد ("+" ".join(old)+")"
    else: desc=(" ".join(old) or "∅")+" ← "+(" ".join(new) or "∅")
    text=f"[ری‌اکشن: {desc} روی پیام {mid}]"
    arrived=time.time()
    return {"kind":"reaction","message_id":mid,
            "reply_for":f"rx-{update_id}" if update_id is not None else f"rx-{mid}-{int(arrived)}",
            "chat_id":chat.get("id"),"user_id":user.get("id"),
            "username":user.get("username"),"text":text,
            "reaction_old":old,"reaction_new":new,"reaction_message_id":mid,
            "context":{"reaction":{"old":old,"new":new,"message_id":mid}},
            "ts":rx.get("date") or int(arrived),"arrived_at":arrived}

def _store_pending_reactions(items):
    """Asleep reactions drained from Worker: local store only, dedupe by
    reply_for; attached to the next enqueued item, never wake alone."""
    path=_pending_reactions_path(); os.makedirs(os.path.dirname(path),exist_ok=True)
    with open(path+".lock","a+") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        seen=set()
        try:
            for line in open(path):
                if line.strip(): seen.add(_item_key(_loads(line)))
        except Exception: pass
        added=0
        with open(path,"a") as f:
            for it in items or []:
                if not isinstance(it,dict) or _item_key(it) in seen: continue
                f.write(json.dumps(it,ensure_ascii=False)+"\n"); seen.add(_item_key(it)); added+=1
            f.flush(); os.fsync(f.fileno())
        return added

def _pop_pending_reactions():
    path=_pending_reactions_path()
    try:
        with open(path+".lock","a+") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            rows=[]
            try:
                for line in open(path):
                    if line.strip():
                        r=_loads(line)
                        if r: rows.append({k:r.get(k) for k in
                            ("reply_for","reaction_old","reaction_new","reaction_message_id","text","ts")})
            except Exception: pass
            if rows:
                tmp=path+".tmp"
                with open(tmp,"w") as f: f.flush(); os.fsync(f.fileno())
                os.replace(tmp,path)
            return rows[-20:]
    except Exception:
        return []

def handle_reaction(rx, st=None, update_id=None):
    """Awake reaction (1.8.0): queue a small event; model may react,
    reply, or no-reply. No typing/status is armed for a reaction."""
    if not isinstance(rx,dict): return False
    user=rx.get("user") or {}; chat=rx.get("chat") or {}
    allowed=None
    if isinstance(st,dict) and st.get("allowed_user_id"): allowed=st.get("allowed_user_id")
    if allowed is None: allowed=ALLOWED or None
    if allowed is None or str(user.get("id"))!=str(allowed): return False
    if str(chat.get("id"))!=str(user.get("id")) or chat.get("type") not in (None,"private"):
        return False
    item=_reaction_item(rx,update_id)
    if _message_replied(item["reply_for"]): return False
    return enqueue(item)


def handle_callback(cb, st=None, update_id=None):
    """Inline-button press (1.7.0): answer promptly, queue only for the
    private owner, exactly-once key cb-<update_id>. Local commands stay
    local; callbacks are model work and merge into the normal batch."""
    if not isinstance(cb, dict):
        return False
    sender = cb.get("from") or {}
    uid = sender.get("id")
    message = cb.get("message") or {}
    chat = message.get("chat") or {}
    # Always stop the client spinner, even for ignored presses.
    try:
        api("answerCallbackQuery", {"callback_query_id": cb.get("id")}, timeout=10)
    except Exception:
        pass
    allowed = None
    if isinstance(st, dict) and st.get("allowed_user_id"):
        allowed = st.get("allowed_user_id")
    else:
        allowed = ALLOWED or None
    if allowed is None or str(uid) != str(allowed):
        return False
    if str(chat.get("id")) != str(uid) or chat.get("type") not in (None, "private"):
        return False
    data = str(cb.get("data") or "")
    if not data:
        return False
    if data == "__cancel__":
        # Glass cancel under status (1.9.2): fully local, no queue/
        # typing/model. Tombstone covers the status target message.
        target = None
        try:
            _st = json.load(open(STATUS_PATH))
            if str(_st.get("for_message_id") or "").isdigit():
                target = int(_st["for_message_id"])
        except Exception:
            pass
        if target is None:
            try: target = max(_known_message_ids()[0] or [0])
            except Exception: target = 0
        tombstone = set_cancel_before_message_id(target + 1)
        try: _bridge_req("/cancel-tombstone", "POST", {"cancel_before_message_id": tombstone}, timeout=5)
        except Exception: pass
        ids = cancel_local_work(tombstone)
        reply = (f"لغو شد؛ {len(ids)} پیام در صف/انجام کنار گذاشته شد. مدل بیدار نشد." if ids else "چیزی برای لغو نیست. مدل بیدار نشد.")
        try: api("sendMessage", {"chat_id": chat.get("id"), "text": reply, "reply_markup": BUTTONS}, timeout=15)
        except Exception: pass
        return True
    reply_for = f"cb-{update_id}" if update_id is not None else f"cb-{cb.get('id')}"
    if _message_replied(reply_for):
        return False
    label = _button_label(message, data)
    text = f"[دکمه: {label}]" if label else f"[دکمه: {data}]"
    if label and label != data:
        text += f" ({data})"
    ctx = {"callback": {"data": data, "label": label,
                        "message": _ctx_message(message)}}
    arrived = time.time()
    item = {"kind": "callback", "message_id": message.get("message_id"),
            "reply_for": reply_for, "chat_id": chat.get("id"),
            "user_id": uid, "username": sender.get("username"),
            "text": text, "callback_data": data, "callback_label": label,
            "callback_message_id": message.get("message_id"),
            "context": ctx, "ts": int(arrived), "arrived_at": arrived}
    if not enqueue(item):
        return False
    arm_typing(chat.get("id"), reply_for)
    try:
        old = json.load(open(STATUS_PATH))
        if old.get("status_message_id"):
            # Pending is durable before STATUS_PATH is overwritten.
            _delete_message_tracked(
                chat.get("id"), old["status_message_id"],
                for_id=old.get("for_message_id"))
    except Exception:
        pass
    try:
        # Status bubble carries NO reply keyboard (1.8.2): deleting a
       # keyboard-bearing status after the final reply drops the 2x2
       # keyboard in clients until the next message. No markup leaves
       # the previous final's keyboard untouched; final restores it.
        out = api("sendMessage", {"chat_id": chat.get("id"),
            "text": "⏳ پیامت رسید، دارم جواب می‌دم…", "reply_markup": STATUS_CANCEL_MARKUP}, timeout=15)
        sid = (out.get("result") or {}).get("message_id")
        if sid:
            parent = os.path.dirname(os.path.abspath(STATUS_PATH))
            os.makedirs(parent, exist_ok=True)
            tmp = f"{STATUS_PATH}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
            with open(tmp, "w") as f:
                json.dump({"chat_id": chat.get("id"), "status_message_id": sid,
                           "for_message_id": reply_for}, f)
            os.replace(tmp, STATUS_PATH)
        api("sendChatAction", {"chat_id": chat.get("id"), "action": "typing"}, timeout=10)
    except Exception:
        pass
    return True

def handle_message(msg, st=None, update_id=None):
    sender = msg.get("from") or {}
    if sender.get("id") != ALLOWED:
        return False  # allowlist: ignore everyone else completely
    chat_obj=msg.get("chat") or {}
    if str(chat_obj.get("id")) != str(sender.get("id")) or chat_obj.get("type") not in (None,"private"):
        return False
    if msg.get("edit_date"): return False  # edited message: no ack/queue (1.9.0)
    if handle_command(msg, update_id): return False  # commands/buttons: no ack
    if msg.get("message_id") and int(msg["message_id"]) < cancel_before_message_id(): return False
    if not (msg.get("text") or msg.get("caption")) and not any(f in msg for f in ("document","photo","video","audio","voice","animation","video_note","sticker")): return False
    # Replied/known guard (1.2.3): a redelivery of an answered or
    # already-queued/claimed message must not re-arm typing/status.
    if msg.get("message_id") is not None and _message_replied(msg.get("message_id")):
        _sweep_orphan_indicators(msg.get("chat", {}).get("id"))
        log(f"replied message {msg.get('message_id')} redelivered; indicators not re-armed")
        return False
    if msg.get("message_id") is not None:
        try:
            if int(msg["message_id"]) in _known_message_ids()[0]:
                log(f"known message {msg.get('message_id')} redelivered; indicators not re-armed")
                return False
        except Exception:
            pass
    # Receipt 👀 first after filters (1.9.0), before download,
    # transcription, queue, typing and status. Callback/reaction/
    # command/button/edit/empty never reach here.
    _ack_emoji=_reaction_choice(msg.get("text") or msg.get("caption") or "", next((f for f in ("document","photo","video","audio","voice","animation","video_note","sticker") if f in msg), None), msg.get("message_id"))
    _ack_reaction(msg["chat"]["id"], msg.get("message_id"), _ack_emoji)
    # Quiet clock starts at arrival: the 4s batching quiet overlaps
    # download/transcription instead of starting after them. The hook
    # waits for the pending marker to clear before claiming the batch.
    arrived_at = time.time()
    pending_path = os.path.join(
        os.path.dirname(os.path.abspath(QUEUE_PATH)),
        f"pending-{msg.get('message_id')}.json")
    try:
        os.makedirs(os.path.dirname(pending_path), exist_ok=True)
        tmp = pending_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"message_id": msg.get("message_id"),
                       "arrived_at": arrived_at}, f)
        os.replace(tmp, pending_path)
    except Exception:
        pass
    item = {"kind": "message", "message_id": msg.get("message_id"),
            "chat_id": msg["chat"]["id"], "user_id": sender["id"],
            "username": sender.get("username"),
            "text": msg.get("text") or msg.get("caption") or "",
            "ts": msg.get("date") or int(time.time()),
            "arrived_at": arrived_at}
    item["reply_for"] = str(msg.get("message_id")) if msg.get("message_id") is not None else None
    _ctx = _message_context(msg)
    if _ctx: item["context"] = _ctx
    if "sticker" in msg and not item["text"]:
        item["text"]="[استیکر]"+((" "+msg["sticker"].get("emoji")) if isinstance(msg.get("sticker"),dict) and msg["sticker"].get("emoji") else "")
    HANDLING_UNTIL[0]=time.time()+180
    for field in ("document", "photo", "video", "audio", "voice", "animation", "video_note", "sticker"):
        if field in msg:
            # Preparation is isolated per item (1.2.3): a malformed
            # attachment, a missing file_id or a failed download must
            # never raise out of handle_message — the message is
            # preserved as a fallback text item and enqueued, so the
            # cloud row can be acked instead of retrying every 15s
            # and re-arming typing/status forever.
            item["attachment"] = field
            try:
                att = msg[field][-1] if field == "photo" and isinstance(
                    msg[field], list) and msg[field] else msg[field]
                if not isinstance(att, dict):
                    raise ValueError(f"malformed {field} attachment")
                item["file_id"] = att.get("file_id")
                item["file_size"] = att.get("file_size")
                if not att.get("file_id"):
                    item["file_error"] = "missing file_id, not downloaded"
                    item["text"] = (item["text"] + f" [پیوست {field} بدون file_id رسید و دانلود نشد]").strip()
                elif (att.get("file_size") or 0) > MAX_FILE:
                    item["file_error"] = "over 20MB, not downloaded"
                else:
                    try:
                        path, err = download_file(att["file_id"],
                                                  att.get("file_name"))
                    except Exception as e:
                        path, err = None, f"download failed: {type(e).__name__}: {e}"
                    item["file_path"] = path
                    if err:
                        item["file_error"] = err
                        item["text"] = (item["text"] + f" [پیوست {field} دانلود نشد: {err}]").strip()
            except Exception as e:
                item["file_error"] = f"attachment preparation failed: {type(e).__name__}: {e}"
                item["text"] = (item["text"] + f" [پیوست {field} آماده‌سازی نشد و دانلود نشد]").strip()
                log(f"attachment preparation failed for message "
                    f"{msg.get('message_id')}: {e}")
            break
    # Voice fast path: transcribe here, before enqueue, so the wake
    # payload already carries the transcript and the agent turn is a
    # single send call. Transcribing inside the agent turn cost a whole
    # extra model round-trip (~62s of a 65s voice reply in live use,
    # while transcription itself took ~1.6s).
    if item.get("attachment") in ("voice", "audio") and item.get("file_path"):
        # Retry once in-listener: a transient empty/failed STT response
        # (seen live: rc=0 with empty stdout) must not push transcription
        # back inside the agent turn, where it costs a model round-trip.
        # Log stderr so the failure cause is never discarded.
        t0 = time.time()
        budget = 60  # total transcription budget, all attempts + fallback
        here = os.path.dirname(os.path.abspath(__file__))
        cf_script = os.path.join(here, "transcribe-cf.py")
        tiny_script = os.path.join(here, "transcribe-tinyasr.py")
        local_script = os.path.join(here, "transcribe-voice.py")
        venv_py = os.path.join(here, ".venv-stt", "bin", "python")
        attempts = [
            ("tinyasr",
             venv_py if os.path.exists(venv_py) else sys.executable,
             tiny_script, 25),
            ("cf-fallback", sys.executable, cf_script, 15),
            ("cf-fallback-2", sys.executable, cf_script, 15),
            # Local fallback: hard 20s cap (also enforced inside the
            # script); it must never block enqueueing the message.
            ("local-fallback",
             venv_py if os.path.exists(venv_py) else sys.executable,
             local_script, 20),
        ]
        for label, python, script, cap in attempts:
            remaining = budget - (time.time() - t0)
            if remaining <= 5:
                log(f"voice transcribe budget {budget}s exhausted")
                break
            timeout = max(5, min(cap, remaining))
            try:
                out = subprocess.run([python, script, item["file_path"]],
                                     capture_output=True, text=True,
                                     timeout=timeout)
                transcript = (out.stdout or "").strip()
                if out.returncode == 0 and transcript:
                    item["transcript"] = transcript
                    item["transcript_engine"] = label
                    _content_emoji=_reaction_choice(transcript,None,msg.get("message_id"),avoid=_ack_emoji)
                    if _content_emoji!=_ack_emoji:
                        _ack_reaction(msg["chat"]["id"],msg.get("message_id"),_content_emoji,phase="content")
                    elapsed = time.time() - t0
                    log(f"voice transcribed in {elapsed:.2f}s "
                        f"({len(transcript)} chars, {label})")
                    if label == "tinyasr":
                        stt_shadow(item["file_path"], transcript, elapsed,
                                   msg.get("message_id"))
                    break
                log(f"voice transcribe {label} failed "
                    f"rc={out.returncode} stdout_len={len(out.stdout or '')} "
                    f"stderr={(out.stderr or '').strip()[-200:]!r}")
            except subprocess.TimeoutExpired:
                log(f"voice transcribe {label} timed out "
                    f"after {timeout:.0f}s (budget {budget}s)")
            except Exception as e:
                log(f"voice transcribe {label} error: {e}")
        else:
            log("voice transcribe failed all attempts; queued without transcript")
    # Enqueue BEFORE arming typing/status (1.2.3): an exception in
    # preparation/enqueue can no longer leave indicators armed for a
    # message that was never queued, and the cloud drain acks only
    # after this enqueue (or its fallback) has preserved the message.
    if msg.get("message_id") is not None and int(msg["message_id"]) < cancel_before_message_id():
        try: os.unlink(pending_path)
        except Exception: pass
        HANDLING_UNTIL[0]=0
        return False  # cancelled during download/transcription
    enqueued=False
    try:
        try:
            enqueued=enqueue(item)
        except Exception as e:
            log(f"enqueue failed for message {msg.get('message_id')}: {e}; "
                f"retrying with fallback text item")
            fallback = {"kind": "message",
                        "message_id": msg.get("message_id"),
                        "chat_id": msg["chat"]["id"], "user_id": sender["id"],
                        "username": sender.get("username"),
                        "text": (item.get("text") or "[پیام بدون متن]") + " [آماده‌سازی پیام کامل نشد؛ متن اصلی حفظ شد]",
                        "ts": msg.get("date") or int(time.time()),
                        "arrived_at": arrived_at,
                        "preparation_error": str(e)[:200], "reply_for": item.get("reply_for"), "context": item.get("context")}
            enqueued=enqueue(fallback)
    finally:
        try:
            os.unlink(pending_path)
        except Exception:
            pass
    HANDLING_UNTIL[0]=0
    if not enqueued:
        return False  # duplicate/cancelled/replied: no typing/status
    if _message_replied(msg.get("message_id")):
        _sweep_orphan_indicators(msg["chat"]["id"])
        return True
    if _indicator_newer_than(msg.get("message_id")):
        return True
    # Instant typing indicator, before any file download or queueing delay.
    # Stays on until send-telegram.py delivers the reply (deletes the file)
    # or the 15-minute expiry backstop passes; taking the item off the queue is NOT the
    # end, because composing the reply is still in progress.
    arm_typing(msg["chat"]["id"], msg.get("message_id"))
    # Live-status message inside the chat (Telegram has no custom top
    # status text): edited at milestones, deleted when the reply lands.
    try:
        # Delete the previous live-status first: rapid consecutive messages
        # must not stack stale status bubbles that the sender can no longer
        # delete (STATUS_PATH only tracks the newest one).
        try:
            old = json.load(open(STATUS_PATH))
            if old.get("status_message_id"):
                _delete_message_tracked(
                    msg["chat"]["id"], old["status_message_id"],
                    for_id=old.get("for_message_id"))
        except Exception:
            pass
        # No reply keyboard on the status bubble (1.8.2, see callback path).
        out = api("sendMessage",
                  {"chat_id": msg["chat"]["id"],
                   "text": "⏳ پیامت رسید، دارم جواب می‌دم…", "reply_markup": STATUS_CANCEL_MARKUP}, timeout=15)
        sid = (out.get("result") or {}).get("message_id")
        if sid and _message_replied(msg.get("message_id")):
            # The final reply landed while the status was being
            # created: delete the just-created bubble, never record it.
            _delete_message_tracked(
                msg["chat"]["id"], sid,
                for_id=msg.get("message_id"))
            _sweep_orphan_indicators(msg["chat"]["id"])
            return True
        if not sid:
            try: os.unlink(STATUS_PATH)
            except Exception: pass
        if sid:
            parent = os.path.dirname(os.path.abspath(STATUS_PATH))
            os.makedirs(parent, exist_ok=True)
            with open(STATUS_PATH, "w") as f:
                json.dump({"chat_id": msg["chat"]["id"],
                           "status_message_id": sid,
                           "for_message_id": msg.get("message_id")}, f)
        # Sending the status message clears the chat action in the
        # client (same as editing it — observed 2026-12-24), so pulse
        # typing again right after it instead of waiting for the
        # watcher's next 3s refresh.
        try:
            api("sendChatAction",
                {"chat_id": msg["chat"]["id"], "action": "typing"},
                timeout=10)
        except Exception:
            pass
    except Exception:
        pass
    return True



def _bridge_req(path, method="GET", body=None, timeout=10):
    bridge = os.environ.get("BRIDGE_URL", "").rstrip("/")
    secret = bridge_secret()
    if not bridge or not secret:
        raise RuntimeError("no bridge configured")
    req = urllib.request.Request(
        bridge + path,
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={"Authorization": f"Bearer {secret}",
                 "Content-Type": "application/json",
                 "User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode() or "{}")


def _known_message_ids():
    ids = set()
    qdir = os.path.dirname(os.path.abspath(QUEUE_PATH))
    for path in (glob.glob(os.path.join(qdir, "claimed-*.jsonl")) + glob.glob(os.path.join(qdir, "processing-*.jsonl")) + [QUEUE_PATH]):
        try:
            for line in open(path):
                if line.strip():
                    mid = _loads(line).get("message_id")
                    if mid is not None:
                        ids.add(int(mid))
        except Exception:
            pass
    replied, through = _read_replied(REPLIED_PATH)
    for key in replied:
        if key.isdigit(): ids.add(int(key))  # exact final only, not -file
    return ids, through


def drain_cf_queue():
    """Converge the two queues (root fix).

    Mode is inferred from heartbeat freshness, so any poll gap >60s
    flips Telegram intake to the CF webhook; a message landing there
    during the transition used to wait for an email wake that the
    resumed heartbeat had already suppressed, while the hook only
    watched the local queue — nobody owned it. The awake listener is
    the single owner of intake: it drains the CF queue into the local
    queue (same handle_message path), acks, and turns the webhook
    off. The CF queue is only a sleep buffer, never a second inbox.
    """
    try:
        health = _bridge_req("/health")
    except Exception:
        return
    if health.get("cancel_before_message_id"):
        set_cancel_before_message_id(health.get("cancel_before_message_id"))
    check_cancel_requested(health)
    # Asleep reactions (1.8.0): stored in Worker meta, never queued/woken
    # there. Drain into local pending store; attached to next item.
    if health.get("pending_reactions"):
        try:
            _rx = _bridge_req("/reactions")
            _items = _rx.get("items") or []
            if _items:
                _store_pending_reactions(_items)
                _bridge_req("/reactions/ack", "POST",
                            {"ids": [i.get("reply_for") for i in _items]})
                log(f"cf drain: {len(_items)} asleep reaction(s) stored locally")
        except Exception as e:
            log(f"cf drain: reactions fetch failed: {e}")
    if not health.get("pending"):
        # Webhook can stay armed with an empty cloud queue (local commands
        # are answered in the Worker and never queued). An awake listener
        # must still reclaim Telegram, or getUpdates stays on 409, poll
        # health never refreshes, and heartbeat age grows while claimed
        # work waits (observed on one install, 2026-12-28).
        try:
            info = _bridge_req("/webhook-info")
            if info.get("url"):
                reclaim_from_webhook()
        except Exception:
            pass
        return
    try:
        items=[]; _after=0
        for _page in range(20):
            _resp=_bridge_req(f"/queue?after_id={_after}&limit=50")
            _batch=_resp.get("items") or []
            items.extend(_batch)
            if not _resp.get("has_more") or not _batch: break
            _after=_resp.get("next_after_id") or _batch[-1].get("id") or _after
    except Exception as e:
        log(f"cf drain: queue fetch failed: {e}")
        return
    known, replied_through = _known_message_ids()
    ack_ids = []
    for it in items:
        # Per-item isolation (1.2.3): one poison row must not abort the
        # drain, lose the acks of the rows before it, or retry forever
        # re-arming typing/status. A row is acked only after it is
        # known/replied, enqueued locally (fallback text item on
        # preparation failure), or preserved in dead-letter.jsonl.
        mid = None
        try:
            mid = it.get("message_id")
            if it.get("callback_data") or str(it.get("reply_for") or "").startswith("cb-"):
                if str(it.get("user_id")) != str(ALLOWED) or str(it.get("chat_id")) != str(ALLOWED):
                    if _dead_letter(it, "callback drain allowlist refused"):
                        ack_ids.append(it["id"])
                    continue
                # Sleep callback row: preserve exact reply_for/context.
                try:
                    _ctx = json.loads(it.get("context") or "null")
                except Exception:
                    _ctx = None
                _item = {"kind": "callback", "message_id": mid,
                         "reply_for": it.get("reply_for") or f"cb-{it.get('update_id')}",
                         "chat_id": it.get("chat_id"), "user_id": it.get("user_id"),
                         "username": it.get("username"), "text": it.get("text") or "",
                         "callback_data": it.get("callback_data"),
                         "callback_message_id": mid, "context": _ctx,
                         "ts": it.get("ts") or int(time.time()),
                         "arrived_at": float(it.get("ts") or time.time())}
                with HANDLE_LOCK:
                    _ok = enqueue(_item)
                if _ok or _message_replied(_item["reply_for"]):
                    if _ok:
                        arm_typing(it.get("chat_id"), _item["reply_for"])
                        if it.get("status_message_id"):
                            try:
                                _parent=os.path.dirname(os.path.abspath(STATUS_PATH)); os.makedirs(_parent,exist_ok=True)
                                _tmp=STATUS_PATH+".tmp"
                                with open(_tmp,"w") as _f: json.dump({"chat_id":it.get("chat_id"),"status_message_id":it["status_message_id"],"for_message_id":_item["reply_for"]},_f)
                                os.replace(_tmp,STATUS_PATH)
                            except Exception: pass
                    ack_ids.append(it["id"])
                elif _dead_letter(it, "callback enqueue refused"):
                    ack_ids.append(it["id"])
                continue
            if mid is None:
                # Poison/id-less row: preserve + ack, never wake empty.
                if _dead_letter(it, "missing message_id"):
                    ack_ids.append(it["id"])
                continue
            if mid is not None and (int(mid) in known or int(mid) <= replied_through or int(mid) < cancel_before_message_id()):
                if int(mid) >= cancel_before_message_id():
                    _ack_reaction(it.get("chat_id"), mid, _reaction_choice(it.get("text") or "",it.get("attachment"),mid))  # drain replaces sleep ack
                # Already local/answered/tombstoned: ack AND drop the CF
                # status bubble, else it stays in chat forever (1.5.4).
                if it.get("status_message_id"):
                    # Pending durable BEFORE the ack below.
                    _delete_message_tracked(
                        it["chat_id"], it["status_message_id"],
                        for_id=mid)
                ack_ids.append(it["id"])
                continue
            # Drop the CF status bubble; handle_message creates the local one.
            if it.get("status_message_id"):
                _delete_message_tracked(
                    it["chat_id"], it["status_message_id"],
                    for_id=mid)
            msg = {"message_id": mid, "date": it.get("ts"),
                   "chat": {"id": it["chat_id"]},
                   "from": {"id": it["user_id"], "username": it.get("username")},
                   "text": it.get("text") or ""}
            try:
                _dctx = json.loads(it.get("context") or "null")
            except Exception:
                _dctx = None
            if _dctx: msg["_context"] = _dctx
            att = it.get("attachment")
            if att and not it.get("file_id"):
                msg["text"] = (msg["text"] + f" [پیوست {att} بدون file_id رسید و دانلود نشد]").strip()
            if att and it.get("file_id"):
                entry = {"file_id": it["file_id"],
                         "file_name": it.get("file_name"),
                         "file_size": it.get("file_size")}
                msg[att] = [entry] if att == "photo" else entry
            with HANDLE_LOCK:
                handled=handle_message(msg, None, it.get("update_id"))
            if handled or int(mid) in _known_message_ids()[0] or _message_replied(mid) or int(mid) < cancel_before_message_id():
                ack_ids.append(it["id"])
            elif _dead_letter(it, "handle_message did not queue"):
                ack_ids.append(it["id"])
            else:
                continue
            if mid is not None:
                known.add(int(mid))
            log(f"cf drain: message {mid} moved to local queue")
        except Exception as e:
            log(f"cf drain: handle {mid} failed: {e}; preserving fallback")
            preserved = False
            try:
                with HANDLE_LOCK:
                    preserved=enqueue({"kind": "message", "message_id": mid,
                             "chat_id": it.get("chat_id"),
                             "user_id": it.get("user_id"),
                             "username": it.get("username"),
                             "text": ((it.get("text") or "") + " [آماده‌سازی پیام کامل نشد؛ متن اصلی حفظ شد]").strip(),
                             "ts": it.get("ts") or int(time.time()),
                             "arrived_at": time.time(),
                             "preparation_error": str(e)[:200], "reply_for": str(mid), "context": (json.loads(it.get("context") or "null") if it.get("context") else None)})
                if not preserved:
                    preserved = _dead_letter(it, "fallback enqueue refused")
            except Exception as e2:
                log(f"cf drain: fallback enqueue {mid} failed: {e2}")
                preserved = _dead_letter(it, e2)
                if preserved:
                    log(f"cf drain: message {mid} preserved in dead-letter.jsonl")
            if preserved:
                ack_ids.append(it["id"])
                if mid is not None:
                    try:
                        known.add(int(mid))
                    except Exception:
                        pass
            # else: leave unacked for the next drain; no typing/status
            # was armed for it, so the retry cannot resurrect indicators.
    # Worker caps /queue/ack at 200 ids; one drain can gather up to
    # 20x50=1000 rows, so ack in chunks of 200 (1.5.4).
    for _i in range(0, len(ack_ids), 200):
        try:
            _bridge_req("/queue/ack", "POST", {"ids": ack_ids[_i:_i+200]})
        except Exception as e:
            log(f"cf drain: ack failed: {e}")
    reclaim_from_webhook()


def cf_drain_watcher():
    while True:
        try:
            drain_cf_queue()
        except Exception:
            pass
        time.sleep(15)

def tinyasr_watcher():
    """Keep the resident TinyASR STT service alive (1.6.0): spawn it if
    the socket is dead, restart seconds after any exit. The service
    itself flock-guards single instance; this watcher is its supervisor
    inside the listener child, so a listener restart also revives STT."""
    here = os.path.dirname(os.path.abspath(__file__))
    script = None
    for name in ("transcribe-tinyasr.py", "transcribe_tinyasr.py"):
        cand = os.path.join(here, name)
        if os.path.exists(cand):
            script = cand; break
    if not script:
        return
    venv_py = os.path.join(here, ".venv-stt", "bin", "python")
    python = venv_py if os.path.exists(venv_py) else sys.executable
    while True:
        try:
            out = subprocess.run([python, script, "--ping"],
                                 capture_output=True, text=True, timeout=25)
            if out.returncode != 0:
                log(f"tinyasr service not up rc={out.returncode} "
                    f"{(out.stderr or '')[-120:]!r}; retry in 10s")
                time.sleep(10); continue
        except Exception as e:
            log(f"tinyasr watcher error: {e}; retry in 10s")
            time.sleep(10); continue
        time.sleep(30)


def stt_shadow(audio_path, tiny_text, tiny_s, message_id):
    """Shadow accuracy log (1.6.0): after TinyASR wins, run Cloudflare
    in a daemon thread (never blocks enqueue/reply) and append timing +
    pseudo-WER/CER vs TinyASR to state/stt-shadow.jsonl (mode 600).
    Opt-in only (1.9.24): BRIDGE_STT_SHADOW=1. No transcript text
    is stored, only lengths/ratios; log rotates at 1MB."""
    if os.environ.get("BRIDGE_STT_SHADOW", "0") != "1":
        return
    def run():
        try:
            import difflib
            here = os.path.dirname(os.path.abspath(__file__))
            cf = None
            for name in ("transcribe-cf.py", "transcribe_cf.py"):
                cand = os.path.join(here, name)
                if os.path.exists(cand):
                    cf = cand; break
            if not cf:
                return
            t0 = time.time()
            out = subprocess.run([sys.executable, cf, audio_path],
                                 capture_output=True, text=True, timeout=45)
            cf_s = time.time() - t0
            cf_text = (out.stdout or "").strip()
            rec = {"ts": int(time.time()), "message_id": message_id,
                   "tiny_s": round(tiny_s, 3), "cf_s": round(cf_s, 3),
                   "tiny_chars": len(tiny_text), "cf_chars": len(cf_text),
                   "cf_ok": bool(out.returncode == 0 and cf_text)}
            if rec["cf_ok"]:
                tw, cw = tiny_text.split(), cf_text.split()
                rec["word_diff_ratio"] = round(
                    1 - difflib.SequenceMatcher(None, tw, cw).ratio(), 4)
                rec["char_diff_ratio"] = round(
                    1 - difflib.SequenceMatcher(None, tiny_text, cf_text).ratio(), 4)
                rec["exact"] = tiny_text == cf_text
            state_dir = _state_dir()
            os.makedirs(state_dir, exist_ok=True)
            path = os.path.join(state_dir, "stt-shadow.jsonl")
            try:
                if os.path.getsize(path) > 1024*1024:
                    os.replace(path, path + ".1")
            except OSError:
                pass
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            log(f"stt shadow mid={message_id} tiny={tiny_s:.2f}s cf={cf_s:.2f}s "
                f"word_diff={rec.get('word_diff_ratio')}")
        except Exception as e:
            log(f"stt shadow error: {e}")
    threading.Thread(target=run, daemon=True).start()


def supervise():
    """Keep the listener child alive: restart it seconds after any exit.

    An external watchdog (hook/cron) typically restarts a dead listener
    only on a throttled schedule, and a gap that long flips the bridge
    to the Cloudflare sleep path mid-conversation. This supervisor is
    the first line: child exit -> restart in 2s (backoff to 30s if it
    keeps dying instantly, reset after 2 stable minutes). If supervisor
    and child are both killed (environment replaced), the external
    watchdog still restarts this script, which re-supervises.
    One supervisor only (STATE_PATH + ".supervisor.lock"); a duplicate
    spawn exits at once, so watchdog + supervisor cannot conflict."""
    parent = os.path.dirname(os.path.abspath(STATE_PATH))
    os.makedirs(parent, exist_ok=True)
    lock = open(STATE_PATH + ".supervisor.lock", "a+")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log("another listener supervisor is running; exiting")
        return 0
    env = os.environ.copy()
    env["TG_LISTENER_CHILD"] = "1"
    child = [None]
    stopping = [False]

    def forward(signum, _frame):
        stopping[0] = True
        if child[0] and child[0].poll() is None:
            child[0].send_signal(signum)

    signal.signal(signal.SIGTERM, forward)
    signal.signal(signal.SIGINT, forward)
    backoff = 2
    while not stopping[0]:
        started = time.time()
        child[0] = subprocess.Popen(
            [sys.executable, os.path.abspath(__file__)] + sys.argv[1:],
            env=env)
        rc = child[0].wait()
        if stopping[0]:
            return 0
        lived = time.time() - started
        if lived >= 120:
            backoff = 2
        log(f"listener child exited rc={rc} after {int(lived)}s; "
            f"restarting in {backoff}s")
        time.sleep(backoff)
        backoff = min(backoff * 2, 30)
    return 0


BOT_COMMANDS = [{"command": "ping", "description": "زنده بودن پل"},
                {"command": "status", "description": "وضعیت پل"},
                {"command": "tokens", "description": "مصرف توکن میوز"},
                {"command": "cancel", "description": "لغو پیام در صف"}]

def ensure_bot_menu(chat_id=None):
    """Command menu + menu button, verified (1.3.1). The old single
    swallowed setMyCommands(default scope only) could silently fail
    or be overridden by a chat/language scope, leaving no menu.
    Now: delete chat-specific override, set default +
    all_private_chats scopes, setChatMenuButton=commands, verify
    with getMyCommands, retry 3x, log every outcome."""
    cmds = json.dumps(BOT_COMMANDS, ensure_ascii=False)
    last = "not-run"
    for attempt in range(1, 4):
        try:
            if chat_id:
                try:
                    api("deleteMyCommands",
                        {"scope": json.dumps(
                            {"type": "chat", "chat_id": int(chat_id)})},
                        timeout=15)
                except Exception:
                    pass
            for scope in ({"type": "default"},
                          {"type": "all_private_chats"}):
                out = api("setMyCommands",
                          {"commands": cmds,
                           "scope": json.dumps(scope)}, timeout=15)
                if not out.get("ok"):
                    raise RuntimeError(
                        f"setMyCommands {scope['type']}: "
                        f"{out.get('description')}")
            if chat_id:
                out = api("setChatMenuButton",
                          {"chat_id": int(chat_id),
                           "menu_button": json.dumps(
                               {"type": "commands"})}, timeout=15)
                if not out.get("ok"):
                    raise RuntimeError(
                        f"setChatMenuButton: {out.get('description')}")
            got = api("getMyCommands",
                      {"scope": json.dumps(
                          {"type": "all_private_chats"})}, timeout=15)
            names = [c.get("command") for c in (got.get("result") or [])]
            if names != ["ping", "status", "tokens", "cancel"]:
                raise RuntimeError(f"getMyCommands verify: {names}")
            log(f"bot menu verified: {names}")
            return names
        except Exception as e:
            last = str(e)[:160]
            log(f"bot menu attempt {attempt}/3 failed: {last}")
            time.sleep(2 * attempt)
    log(f"bot menu FAILED after 3 attempts: {last}")
    return []

def main():
    if os.environ.get("TG_LISTENER_CHILD") != "1":
        return supervise()
    parent = os.path.dirname(os.path.abspath(STATE_PATH))
    os.makedirs(parent, exist_ok=True)
    lock = open(STATE_PATH + ".lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log("another listener instance is running; exiting")
        return 0
    # SIGCHLD stays default (1.9.24): SIG_IGN made every
    # subprocess.run in this process report returncode=0, hiding
    # STT/watcher failures. Detached children are reaped explicitly
    # by _reap_detached() instead.
    # Typing watcher thread: refreshes the indicator itself and revives
    # the standalone typing_refresher.py backup; resumes from
    # TYPING_PATH immediately after any restart.
    threading.Thread(target=typing_watcher, daemon=True).start()
    threading.Thread(target=tinyasr_watcher, daemon=True).start()
    threading.Thread(target=heartbeat_watcher, daemon=True).start()
    threading.Thread(target=queue_claimer, daemon=True).start()
    threading.Thread(target=usage_watcher, daemon=True).start()
    # Startup = awake declaration: converge sleep-buffer items first.
    drain_cf_queue()
    threading.Thread(target=cf_drain_watcher, daemon=True).start()
    offset = load_offset()
    fails = {}
    threading.Thread(target=ensure_bot_menu,
                     args=(ALLOWED,), daemon=True).start()
    log(f"listener up, offset={offset}")
    backoff = 2
    while True:
        try:
            # 25s long poll, not 50s: the poll-health gates (heartbeat
            # watcher + hook backup heartbeat, both 45s) must stay above
            # one poll cycle or a healthy idle listener looks dead.
            resp = api("getUpdates",
                       {"offset": offset, "timeout": 25,
                        "allowed_updates": json.dumps(["message", "callback_query", "message_reaction"])},
                       timeout=40)
            if not resp.get("ok"):
                desc = str(resp.get("description") or "")
                if resp.get("error_code") == 429:
                    _ra = _retry_after_of(resp) or backoff
                    log(f"poll 429; retry in {_ra}s")
                    time.sleep(max(0.0, min(float(_ra), 300.0)))
                    continue
                if "Conflict" in desc or "webhook" in desc:
                    raise urllib.error.HTTPError(
                        "getUpdates", 409, desc, None, None)
                raise RuntimeError(f"getUpdates not ok: {desc}")
            LAST_POLL_OK[0] = time.time()
            try:
                with open(STATE_PATH + ".poll-ok", "w") as f:
                    f.write(str(int(time.time())))
            except Exception:
                pass
            backoff = 2
            _updates = resp.get("result") or []
            def _prio(u):
                m = u.get("message") or {}
                t = (m.get("text") or "").strip()
                if "callback_query" in u or t.startswith(("/cancel", "/ping", "/status", "/tokens")) or t in BUTTON_CMDS:
                    return 0
                if "message_reaction" in u:
                    return 1
                return 2
            _updates = sorted(_updates, key=_prio)
            for upd in _updates:
                if "message_reaction" in upd:
                    try:
                        with HANDLE_LOCK:
                            handle_reaction(upd["message_reaction"], None, upd.get("update_id"))
                    except Exception as e:
                        log(f"handle_reaction error (update {upd.get('update_id')}): {e}")
                        if not _dead_letter(upd.get("message_reaction") or upd, e):
                            break  # not preserved: offset stays
                elif "callback_query" in upd:
                    try:
                        with HANDLE_LOCK:
                            handle_callback(upd["callback_query"], None, upd.get("update_id"))
                    except Exception as e:
                        log(f"handle_callback error (update {upd.get('update_id')}): {e}")
                        if not _dead_letter(upd.get("callback_query") or upd, e):
                            break
                elif "message" in upd:
                    try:
                        with HANDLE_LOCK:
                            handle_message(upd["message"], None, upd.get("update_id"))
                    except Exception as e:
                        fails[upd["update_id"]] = fails.get(upd["update_id"], 0) + 1
                        log(f"handle_message error (update "
                            f"{upd.get('update_id')}, attempt "
                            f"{fails[upd['update_id']]}): {e}")
                        if fails[upd["update_id"]] < 3:
                            break  # retry same update; offset not advanced
                        log(f"update {upd.get('update_id')} poison after 3 attempts; skipping")
                        if not _dead_letter(upd.get("message") or upd, e):
                            break
                offset = max(offset, upd["update_id"] + 1)
                save_offset(offset)
        except urllib.error.HTTPError as e:
            if e.code == 409:
                # Webhook armed while we are awake: reclaim Telegram
                # instead of dying/backing off into the sleep path.
                log("409 conflict (webhook armed); reclaiming via "
                    "/webhook-off")
                if reclaim_from_webhook():
                    # Do NOT refresh poll-ok: no poll has succeeded yet.
                    time.sleep(2)
                    continue
                log(f"reclaim failed; retry in {backoff}s")
            else:
                log(f"poll HTTP {e.code}: {e}; retry in {backoff}s")
            time.sleep(backoff)
            backoff = min(backoff * 2, 10)
        except Exception as e:  # network hiccup: back off, never die
            log(f"poll error: {e}; retry in {backoff}s")
            time.sleep(backoff)
            backoff = min(backoff * 2, 10)


if __name__ == "__main__":
    sys.exit(main())
