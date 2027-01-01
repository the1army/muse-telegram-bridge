#!/usr/bin/env python3
"""Send a Telegram message/file as the bridge bot.

Usage:
  TELEGRAM_CRED=custom.telegram-bridge python3 scripts/send-telegram.py text <chat_id> [--for <message_id>] <text>
  TELEGRAM_CRED=custom.telegram-bridge python3 scripts/send-telegram.py file <chat_id> [--for <message_id>] <path> <caption...>

Exactly-once: the final reply to an incoming message MUST carry
--for <that message_id> (one final bubble; interim progress only via
`status` edits; max id for a batch, a unique token for proactive
messages). CONTRACT (1.5.4): a file-only final answer MUST use the
numeric --for <id>; "<id>-file" is ONLY a companion/partial send
alongside a final text that is still owed — a lone "<id>-file" never
counts as the final reply (batch stays unanswered, is recovered by
the 600s worker-timeout / failure-marker path with the 900s lease as
backstop, and a later numeric final is not blocked as duplicate). A second send with
the same --for — e.g. a duplicate worker wake answering the same
message — is refused by a file-lock gate checked before synthesis
and again atomically with the durable "sending" reservation after
it; the replied lock itself is never held across synthesis or the
Telegram network call (1.9.19) (REPLIED_PATH, default
./telegram-replied.jsonl). Text/file WITHOUT
--for is refused outright: inferring the id from STATUS_PATH would
misattribute a stale duplicate worker's late send to whatever newer
message is live by then, deliver the old answer again, and block the
new message's real reply. `status` accepts --for too; a stale worker
whose message is no longer live then no-ops instead of overwriting the
newer message's status. If no live status exists (e.g. a file was sent
first and work continues), `status --for <id>` recreates a fresh status
for that id — unless the final reply for that id already went out or a
newer message was already answered (a stale worker then no-ops instead
newer message's status. A NON-VOICE file send REQUIRES a caption and
a captionless non-voice file is refused outright; with the numeric
--for <id> that file+caption is the one final answer bubble, while
--for <id>-file is only a companion partial (see contract above).
Voice files (.ogg/.oga/.opus) never carry a caption: any caption is
stripped and captionless voice is accepted.

Token stays in Muse Secure Vault; this script only uses its surrogate
URL segment via TELEGRAM_CRED. Raw token never in env, code or chat.

Typing: `typing <chat_id> [seconds]` arms TYPING_PATH (default
./telegram-typing.json, shared with listener.py) and starts the
standalone typing_refresher.py process; together with the listener's
typing_watcher thread it refreshes the typing indicator every 3s and
resumes it after a listener restart, until the reply is sent or the
expiry (15-minute backstop) passes. Every successful `status` edit also
renews the expiry and revives the refresher, so typing cannot die
mid-work on a long task. `typing-stop <chat_id>` disarms it. Sending
text or a file deletes TYPING_PATH first, so typing stops the moment
the reply goes out. Only arm typing while actively working on the
user's message, never when idle.

Live status: listener.py/worker send an editable status message inside the
chat and record it in STATUS_PATH (default ./telegram-status.json, shared).
`status <chat_id> --for <id> <text>` edits it to say exactly what is
happening now (recreating it first if none is live and the reply has
not gone out yet); sending text/file deletes it so no stale status
remains. `delete
<chat_id> <message_id>` deletes a status message by id (sleep path, where
the id comes from the queue row's status_message_id).
"""
import contextlib
import errno
import fcntl
import http.client
import json
import mimetypes
import os
import re
import socket
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

# --- 1.9.14: self-load config.env before any allowlist/env read ---
# Root cause of the 127s delay on one install (msg 646): timing-first-action was
# invoked with an empty environment, ALLOWED_USER_ID was missing, the
# allowlist refused, and the model burned ~120s debugging timing.
# The send script now loads the install's own config.env itself,
# located relative to this file (beside it, or one level up for the
# repo layout scripts/..), or $BRIDGE_DIR/config.env when set.
# Existing environment values always win and are never overwritten;
# nothing is printed or logged. Fail-open: a missing/unreadable
# config never blocks sending by itself.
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
                continue  # real environment wins, never overwrite
            val = val.strip()
            if len(val) >= 2 and val[0] == val[-1] and val[0] in "\"'":
                val = val[1:-1]
            # Expand $VAR/${VAR}/~ from env + values loaded so far
            # (config.env uses $HOME and $BRIDGE_DIR). Unknown vars
            # stay literal rather than silently becoming empty paths.
            def _exp(m):
                name = m.group(1) or m.group(2)
                return os.environ.get(name, m.group(0))
            val = re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)",
                         _exp, val)
            os.environ[key] = os.path.expanduser(val)
        break  # first existing config.env is the install's config

try:
    _load_bridge_config()
except Exception:
    pass  # fail-open: config autoload must never break sending

try:
    import bridge_timing as _timing
except Exception:  # timing must never break sending
    _timing = None
try:
    import bridge_locks as _locks
except Exception:  # lock discipline must never break sending
    _locks = None


_BATCH_CACHE = {}
_VOICE_WANT_CACHE = {}
_STYLE_CACHE = {}


def _batch_files(include_queue=True):
    """Batch files for --for lookups, active first (1.9.19, P2-7).
    The batch being answered is claimed (or still queued); archived
    processing-* files are only a fallback and are capped to the 50
    newest, so a long-lived install does not glob+read its whole
    archive on every send, inside the replied lock."""
    import glob as _glob
    state = _state_dir()
    files = []
    pats = ["claimed-*.jsonl"]
    if include_queue:
        pats.append("queue.jsonl")
        pats.append("telegram-queue.jsonl")
    for pat in pats:
        try:
            files += _glob.glob(os.path.join(state, pat))
        except Exception:
            pass
    try:
        archived = _glob.glob(os.path.join(state, "processing-*.jsonl"))
    except Exception:
        archived = []
    def _mt(path):
        try:
            return os.path.getmtime(path)
        except OSError:
            return 0
    files += sorted(archived, key=_mt, reverse=True)[:50]
    return sorted(files, key=_mt, reverse=True)


def _find_batch(for_id):
    """(rows, ids, retry) for the --for batch, cached per process:
    one send asks for the same batch several times (voice decision,
    style, reserve/status/sent timing) and the batch cannot change
    under it. Rows are the parsed dict lines of the matching file."""
    base = str(for_id).removesuffix("-file")
    if base in _BATCH_CACHE:
        return _BATCH_CACHE[base]
    target = int(base) if base.isdigit() else None
    found = ([], [base], 0)
    for path in _batch_files():
        rows = []
        try:
            with open(path) as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    try:
                        rec = json.loads(line)
                    except Exception:
                        continue
                    if isinstance(rec, dict):
                        rows.append(rec)
        except OSError:
            continue
        if not rows:
            continue
        ids = []
        retry = 0
        for rec in rows:
            key = rec.get("reply_for")
            if key is None or str(key) == "":
                key = rec.get("message_id")
            if key is not None:
                ids.append(str(key))
            stamp = rec.get("_recovery")
            if isinstance(stamp, dict):
                try:
                    retry = max(retry, int(stamp.get("retries") or 0))
                except Exception:
                    pass
        if target is not None:
            mids = [r.get("message_id") for r in rows
                    if isinstance(r.get("message_id"), int)]
            if not mids or target not in mids or max(mids) != target:
                continue
        elif not ids or ids[-1] != base:
            continue
        found = (rows, ids or [base], retry)
        break
    _BATCH_CACHE[base] = found
    return found


def _timing_record(stage, for_id, retry=0):
    if _timing is None or for_id is None:
        return
    try:
        _rows, ids, found_retry = _find_batch(for_id)
        _timing.record(stage, ids, retry=found_retry or retry,
                       state_dir=_state_dir())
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


def api_url(method):
    surrogate = str(dynamic_credential_entry(TELEGRAM_CRED)["surrogate"]).strip()
    url = f"https://{TELEGRAM_HOST}/bot{surrogate}/{method}"
    ensure_allowed_url(url, [TELEGRAM_HOST])
    return url


TYPING_PATH = os.environ.get("TYPING_PATH", "./telegram-typing.json")
STATUS_PATH = os.environ.get("STATUS_PATH", "./telegram-status.json")
REPLIED_PATH = os.environ.get("REPLIED_PATH", "./telegram-replied.jsonl")


# --- final-send recovery: normalized transport + delete tracking ---
# Every Telegram call returns one dict shape. HTTPError bodies are
# read (bounded, redacted) instead of raised, so a definite 403/429
# can never again masquerade as an ambiguous locked final (msgs
# 790/796). Pre-dispatch failures (credential/DNS/refused/TLS) are
# definite; timeout/reset/EOF/invalid-JSON after dispatch and 5xx
# are ambiguous and are never auto-retried.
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
        # An intermediary can return its own status with a copied or
        # fabricated body; the pair cannot prove non-acceptance.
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
    """Classify a transport exception pre- vs post-dispatch."""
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
        # A TLS failure can also strike while reading the response,
        # after Telegram accepted the request: ambiguous, not definite.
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

def _execute_tg_request(req, method, timeout):
    if _locks is None:
        # Fail closed: sending/deleting/editing without serialization
        # can duplicate finals and orphan status bubbles.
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
        # Quarantine instead of silently resetting tracking to empty;
        # the next write must not overwrite the only copy.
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
    acks, with backoff 5/15/60/300. Only ok / not-found clears the
    pending entry, and status_deleted is recorded only after that
    clear (never the false 0.019s deletion of msg 790)."""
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
        out = call("deleteMessage",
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
            _timing_record("status_deleted", for_id)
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


def call(method, payload=None, files=None, timeout=60):
    try:
        url = api_url(method)
    except Exception as e:
        return _transport_dict(
            "credential", "pre_dispatch", False,
            f"{type(e).__name__}: {e}", error_code=None)
    try:
        if files:
            boundary = uuid.uuid4().hex
            body = b""
            for k, v in (payload or {}).items():
                body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                         f'name="{k}"\r\n\r\n{v}\r\n').encode()
            for field, path in files.items():
                name = os.path.basename(path).replace(chr(34), "_")
                ctype = mimetypes.guess_type(name)[0] or "application/octet-stream"
                body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                         f'name="{field}"; filename="{name}"\r\n'
                         f"Content-Type: {ctype}\r\n\r\n").encode()
                with open(path, "rb") as fh:
                    body += fh.read() + b"\r\n"
            body += f"--{boundary}--\r\n".encode()
            req = urllib.request.Request(url, data=body, method="POST", headers={
                "Content-Type": f"multipart/form-data; boundary={boundary}"})
        else:
            req = urllib.request.Request(
                url, data=json.dumps(payload).encode(), method="POST",
                headers={"Content-Type": "application/json"})
    except Exception as e:
        return _transport_dict("local", "pre_dispatch", False,
                               f"{type(e).__name__}: {e}",
                               error_code=400)
    return _execute_tg_request(req, method, timeout)


# --- 1.3.1 audit helpers ---
MAX_TEXT_LEN = 4096
MAX_CAPTION_LEN = 1024

def _utf16_len(text):
    """Telegram counts UTF-16 code units, not Python code points."""
    return len(str(text or "").encode("utf-16-le")) // 2
VOICE_MAX_CHARS = 600
VOICE_MAX_SENTENCES = 6
LONG_VOICE_INTRO = "جوابش طولانیه، نوشتاری می‌فرستم"
VOICE_QUOTA_STATUS = "⏳ سقف صدای جمینی پر شده؛ با صدای پشتیبان مانا جواب می‌دهم…"
VOICE_NEUTRAL_STATUS = "⏳ صدای جمینی الان در دسترس نیست؛ با صدای پشتیبان مانا جواب می‌دهم…"
VOICE_GANJI_STATUS = "⏳ صدای پشتیبان مانا هم نشد؛ با صدای پشتیبان گنجی جواب می‌دهم…"
VOICE_GANJI_MALE_STATUS = "⏳ صدای جمینی در دسترس نیست؛ با صدای پشتیبان مردانه گنجی جواب می‌دهم…"
# 1.9.3: fallback notice must stay visible long enough to be read
# before the status bubble is deleted and the final voice is sent.
VOICE_NOTICE_MIN_SECONDS = 4.0
STATUS_CANCEL_MARKUP = json.dumps({"inline_keyboard": [[{"text": "🛑 لغو", "callback_data": "__cancel__"}]]}, ensure_ascii=False)

def _safe_error(e, limit=120):
    """Redacted, surrogate-free error text for stdout (1.3.1)."""
    return _redact_text(e, limit)

def _emit(obj):
    print(json.dumps(obj, ensure_ascii=False).encode(
        "utf-8", "replace").decode("utf-8", "replace"))

def _voice_unspeakable_reason(text):
    """Markdown/url/table/code must not be read aloud (1.3.1)."""
    t = text or ""
    if "```" in t or "`" in t:
        return "code"
    if re.search(r"https?://|www\.", t):
        return "url"
    if re.search(r"(?m)^\s*\|.*\|\s*$", t) or re.search(r"(?m)^\s*[-|:\s]{5,}$", t) and "|" in t:
        return "table"
    if re.search(r"(?m)\*\*|__|\[[^\]]+\]\([^)]+\)|^\s*#{1,6}\s", t):
        return "markdown"
    return None

def _voice_length_error(text):
    """Return (error, detail) or None. Enforced BEFORE synthesis and
    BEFORE any send attempt is recorded, so the model can resend a
    shorter voice (or --force-text) with the same --for (1.3.1)."""
    t = (text or "").strip()
    if not t:
        return ("empty_text", "voice text is empty")
    bad = _voice_unspeakable_reason(t)
    if bad:
        return ("voice_unspeakable",
                f"voice text contains {bad}; resend plain spoken text "
                f"(max {VOICE_MAX_CHARS} chars / {VOICE_MAX_SENTENCES} "
                "sentences) or use --force-text with the same --for")
    sentences = [s for s in re.split(r"[.!?؟…]+", t) if s.strip()]
    if len(t) > VOICE_MAX_CHARS or len(sentences) > VOICE_MAX_SENTENCES:
        return ("voice_too_long",
                f"voice is {len(t)} chars / {len(sentences)} sentences; "
                f"max {VOICE_MAX_CHARS} chars / {VOICE_MAX_SENTENCES} "
                "sentences. PREFER resending a shorter spoken answer "
                "with the same --for (voice in = voice out); use "
                "--force-text only when a list/link/table is essential")
    return None

class _GeminiError(RuntimeError):
    def __init__(self, conn, code=None, msg=""):
        self.conn = conn; self.code = code
        super().__init__(msg or f"gemini {conn} HTTP {code}")
    @property
    def is_quota(self):
        return self.code == 429
    @property
    def is_bad_key(self):
        return self.code in (401, 403)

def _state_dir():
    """Canonical bridge state directory (1.9.19, P2-6): queue, claimed
    batches, outbox.lock and the timing log all live in ONE directory,
    whichever env this process was started with. BRIDGE_STATE_DIR
    wins; otherwise the queue directory (claimed batches sit beside
    the queue); REPLIED_PATH's directory is only the last fallback.
    The listener derives the same directory, so a split QUEUE_PATH /
    REPLIED_PATH layout can no longer create two outbox locks or two
    timing logs."""
    env = os.environ.get("BRIDGE_STATE_DIR") or ""
    if env:
        return os.path.dirname(os.path.abspath(
            os.path.join(env, "queue.jsonl")))
    queue = os.environ.get("QUEUE_PATH") or ""
    if queue:
        return os.path.dirname(os.path.abspath(queue))
    return os.path.dirname(os.path.abspath(REPLIED_PATH))

def ensure_refresher():
    """Start typing_refresher.py if not already running (TYPING_PATH +
    ".lock" held = running; a duplicate spawn would just exit)."""
    try:
        parent = os.path.dirname(os.path.abspath(TYPING_PATH))
        os.makedirs(parent, exist_ok=True)
        spawn = False
        with open(TYPING_PATH + ".lock", "a+") as probe:
            try:
                fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                spawn = True
                fcntl.flock(probe, fcntl.LOCK_UN)
            except OSError:
                pass
        if spawn:
            here = os.path.dirname(os.path.abspath(__file__))
            with open(TYPING_PATH + ".log", "a") as logf:
                subprocess.Popen(
                    [sys.executable,
                     os.path.join(here, "typing_refresher.py")],
                    stdout=logf, stderr=logf,
                    stdin=subprocess.DEVNULL, start_new_session=True,
                    env=os.environ.copy())
    except Exception:
        pass


def _for_replied(for_id):
    """True when the final reply for this id is already recorded
    (1.2.3): status/typing for a replied id must never resurrect."""
    if for_id is None:
        return False
    done, through = _replied_done(REPLIED_PATH)
    return _is_done(for_id, done, through)


def _sweep_orphans(chat_id, through_id=None):
    """Orphan sweep (1.2.3): delete typing/status indicators whose
    message is replied or at/below through_id. A failed status
    delete is durably tracked (delete-pending) and the tracking
    file is kept; status_deleted is recorded by the central helper
    only after a real ok/not-found. Due pending deletes for other
    (already overwritten) bubbles are retried."""
    through = None
    if through_id is not None and not str(through_id).endswith("-file"):
        base = str(through_id)
        if base.isdigit():
            through = int(base)
    swept = 0
    exclude = set()
    for path, key in ((TYPING_PATH, "message_id"),
                      (STATUS_PATH, "for_message_id")):
        try:
            info = json.load(open(path))
        except Exception:
            continue
        mid = info.get(key)
        if mid is None:
            if through_id is None:
                continue
        else:
            base = str(mid).removesuffix("-file")
            if not (_for_replied(base) or (through is not None and base.isdigit()
                                           and int(base) <= through)
                    or (through_id is not None and base == str(through_id))):
                continue
        if path == STATUS_PATH and info.get("status_message_id"):
            exclude.add(_delete_key(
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
        _sweep_delete_pending(exclude=exclude)
    except Exception:
        pass
    return swept

def renew_typing(chat_id, for_id, seconds=900):
    """Extend typing while work is provably ongoing.

    Called on every successful live-status edit: updating status means
    the agent is still working, so push TYPING_PATH's expiry out and
    revive the refresher if it died. Without this, typing expired
    minutes after the incoming message (or died with a reaped refresher)
    and never came back during long work. If the flag already expired
    and was deleted, a successful status edit is proof of ongoing work,
    so re-arm it fresh for this message. Only ever for this
    chat/message, and only on a status edit — an idle bot still never
    shows "typing...". Expiry is a 15-minute backstop (matching the
    claimed-batch recovery window), not the normal stop: the reply
    deletes the flag the moment it lands."""
    if _for_replied(for_id):
        _sweep_orphans(chat_id, for_id)
        return False
    try:
        try:
            info = json.load(open(TYPING_PATH))
        except Exception:
            info = {"chat_id": int(chat_id),
                    "message_id": int(for_id) if str(for_id).isdigit()
                    else for_id}
        if str(info.get("chat_id")) != str(chat_id):
            return
        if (for_id is not None and info.get("message_id") is not None
                and str(info.get("message_id")) != str(for_id)):
            return
        info["expires"] = int(time.time()) + seconds
        tmp = f"{TYPING_PATH}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        with open(tmp, "w") as f:
            json.dump(info, f)
        os.replace(tmp, TYPING_PATH)
    except Exception:
        return False
    ensure_refresher()
    return True


def disarm_typing():
    try:
        os.unlink(TYPING_PATH)
    except OSError:
        pass


def clear_status(chat_id, for_id=None):
    """Orphan sweep on the final reply (1.2.3): delete typing/status
    for this or any older/replied message; a newer incoming message's
    indicators must survive an older reply landing after it."""
    _sweep_orphans(chat_id, for_id)




def _voice_reply_enabled():
    """Text-only switch (1.9.19, B-6): BRIDGE_VOICE_REPLY=off turns
    every voice reply off, including voice-to-voice and an explicit
    voice command (it is sent as text instead). Unset = enabled, so
    existing installs that already have voice keep it untouched; a
    fresh install that answers "text only" sets it to off and needs
    no Gemini key at all."""
    val = (os.environ.get("BRIDGE_VOICE_REPLY") or "").strip().lower()
    if not val:
        val = (_bridge_config_value("BRIDGE_VOICE_REPLY")
               or "").strip().lower()
    return val not in ("off", "0", "false", "no", "text", "text-only",
                       "text_only", "never")


def _reply_wants_voice(for_id):
    """Incoming voice/audio/video_note or explicit voice ask => voice
    reply (1.2.5, hardened 1.3.1): target must be the batch max id,
    negative intent ("ویس نفرست") wins. Cached per process and read
    from the shared batch lookup (1.9.19, P2-7)."""
    if not _voice_reply_enabled():
        return False
    base = str(for_id).removesuffix("-file")
    if base in _VOICE_WANT_CACHE:
        return _VOICE_WANT_CACHE[base]
    rows, _ids, _retry = _find_batch(for_id)
    ask = re.compile(
        r"(با صدا|صوتی جواب|ویس بده|ویس بفرست|صداتو بفرست|صدا بفرست|"
        r"با ویس جواب بده|ویس جواب بده|voice please|reply (?:with )?voice|"
        r"voice reply|send (?:a )?voice)", re.I)
    neg = re.compile(
        r"(ویس نفرست|صدا نفرست|با صدا جواب نده|ویس نده|متن بفرست|"
        r"متنی جواب بده|نوشته بفرست|no voice|don'?t send voice|text only)",
        re.I)
    result = False
    for r in rows:
        txt = ((r.get("text") or "") + " " +
               (r.get("transcript") or "") + " " +
               (r.get("caption") or ""))
        if neg.search(txt):
            _VOICE_WANT_CACHE[base] = False
            return False
    for r in rows:
        if r.get("attachment") in ("voice", "audio", "video_note"):
            result = True
            break
        txt = ((r.get("text") or "") + " " +
               (r.get("transcript") or "") + " " +
               (r.get("caption") or ""))
        if ask.search(txt):
            result = True
            break
    _VOICE_WANT_CACHE[base] = result
    return result


# Per-reply requested voice style (1.9.9): when the owner asks for a
# special tone ("با ترنم حرف بزن", "صداتو بچه‌گونه کن") that request must
# reach the Gemini synthesis style of THAT voice, not stay a normal
# preset. Root 2026-12-29 msg 705: explicit childlike+sing-song ask,
# reply voice still used only the fixed preset. Detection reads the
# same --for batch as _reply_wants_voice; the model may also pass
# --voice-style explicitly, which wins.
_VOICE_STYLE_MAP = [
    (r"ترنم|آهنگین", "با ترنم و آهنگین و کشیده، مثل لالایی/ترانه حرف بزن"),
    (r"بچه[‌ ]?گونه|بچگونه|دختربچه|صدای بچه|بچه[‌ ]?طور",
     "با صدای بچه‌گونه دخترانه، ناز و شیرین و لوس حرف بزن"),
    (r"آواز|خوانندگی|بخونش|ترانه بخون", "آوازخوان و ملودیک بخون"),
    (r"زمزمه|پچ[‌ ]?پچ|در گوشی", "آرام و زمزمه‌وار حرف بزن"),
    (r"لوس|عشوه|ناز و ادا", "لوس و با ناز و عشوه حرف بزن"),
    (r"عصبانی|داد بزن|با عصبانیت", "عصبانی و تند حرف بزن"),
    (r"غمگین|با گریه|گریه[‌ ]?طور", "غمگین و بغض‌دار حرف بزن"),
    (r"شاد و پرانرژی|هیجانی|با هیجان", "شاد و پرانرژی و هیجانی حرف بزن"),
    (r"خواب[‌ ]?آلود|خسته و خواب", "خواب‌آلود و آرام حرف بزن"),
    (r"آهسته|یواش|آروم حرف", "آهسته و آرام حرف بزن"),
    (r"تند و سریع|سریع حرف", "تند و سریع حرف بزن"),
    (r"جدی و رسمی|خیلی رسمی", "جدی و رسمی حرف بزن"),
]
_VOICE_STYLE_CTX = re.compile(
    r"(صدا|لحن|حرف بزن|جواب بده|بگو|بخون|کن|باشه|می[‌ ]?خوام)")

def _style_from_text(txt):
    """Requested tone instruction from one owner message, or ''."""
    txt = (txt or "").strip()
    if not txt:
        return ""
    found = []
    for pat, instr in _VOICE_STYLE_MAP:
        if re.search(pat, txt) and _VOICE_STYLE_CTX.search(txt):
            if instr not in found:
                found.append(instr)
    m = re.search(r"لهجه\s+([\w‌]{2,20})", txt)
    if m and _VOICE_STYLE_CTX.search(txt):
        found.append(f"با لهجه {m.group(1)} حرف بزن")
    if not found:
        # Generic patterns need a tone hint (1.9.19, P2-5): ordinary
        # sentences like "با من حرف بزن" / "با سعید حرف بزن" /
        # "صداتو قطع کن" are conversation, not a requested tone, and
        # must not become "لحن: من" in the synthesis style.
        _stop = {"من", "تو", "شما", "او", "ما", "خودت", "خودم", "باهام",
                 "باهات", "صدا", "ویس", "متن", "قطع", "وصل", "زیاد",
                 "کم", "همه", "کسی", "اونا", "این", "اون"}
        _hint = re.compile(
            r"(لحن|صدا|لهجه|ترنم|ناز|شیطنت|عشوه|محبت|مهربون|آرامش|"
            r"هیجان|غم|شادی|شاد|خنده|گریه|زمزمه|آواز|بچه|دختر|مردانه|"
            r"زنانه|رسمی|خودمونی|محاوره|کتابی|شاعرانه|لالایی|خواب|"
            r"خسته|عصبانی|جدی|شوخی|طنز|بلند|آروم|آهسته|یواش|تند|سریع|"
            r"گونه|طور|وار|انه|لوس|بغض|پرانرژی|احساسی|گرم|سرد|خشک)")
        for pat, need_hint in (
                (r"صدا(?:ت|تو|ی)?\s+(.{2,40}?)\s+کن", True),
                (r"با\s+(.{2,40}?)\s+(?:حرف بزن|جواب بده|بگو)", True),
                (r"لحن\s+(.{2,40}?)\s+(?:داشته باش|بگیر|باشه)", False)):
            m = re.search(pat, txt)
            if not m:
                continue
            desc = m.group(1).strip(" ،.")
            words = desc.split()
            if (not desc or desc in _stop or "خاص" in desc
                    or (words and words[0] in _stop)
                    or (need_hint and not _hint.search(desc))):
                continue
            found.append(f"دقیقاً با این لحن درخواستی کاربر بخون: {desc}")
            break
    return "؛ ".join(found)

def _requested_voice_style(for_id):
    """Tone the owner asked for in the --for batch, or '' (1.9.9).
    Cached, shared batch lookup (1.9.19, P2-7)."""
    base = str(for_id).removesuffix("-file")
    if base in _STYLE_CACHE:
        return _STYLE_CACHE[base]
    rows, _ids, _retry = _find_batch(for_id)
    styles = []
    for r in rows:
        txt = ((r.get("text") or "") + " " +
               (r.get("transcript") or "") + " " +
               (r.get("caption") or ""))
        st = _style_from_text(txt)
        if st and st not in styles:
            styles.append(st)
    result = "؛ ".join(styles)
    _STYLE_CACHE[base] = result
    return result


def _replied_done(path):
    """Done ids + compaction sentinel; corrupt lines skipped per-line
    so one bad line never hides later replied/sentinel rows (1.3.1)."""
    done = set(); through = 0
    try:
        fh = open(path)
    except OSError:
        return done, through
    with fh:
        for line in fh:
            if not line.strip():
                continue
            try:
                rec = json.loads(line)
            except Exception:
                continue
            if not isinstance(rec, dict):
                continue
            key = str(rec.get("for"))
            if key == "__compacted_through__":
                try:
                    through = max(through, int(rec.get("through") or 0))
                except (TypeError, ValueError):
                    pass
            elif key == "__compacted_ranges__":
                try:
                    for lo, hi in rec.get("ranges") or []:
                        for i in range(int(lo), int(hi) + 1):
                            done.add(str(i))
                except Exception:
                    pass
            elif rec.get("for") is not None:
                done.add(key)
    return done, through

def _is_done(for_id,done,through):
    key=str(for_id); base=key[:-5] if key.endswith("-file") else key
    return key in done or (base.isdigit() and int(base)<=through)
def _attempts_path(replied_path):
    # One state dir for every reader/writer (1.9.24): BRIDGE_STATE_DIR
    # or the queue dir, exactly like listener._state_dir and the hook.
    # The replied dir is only the fallback when neither is configured,
    # so split QUEUE_PATH/REPLIED_PATH layouts cannot diverge.
    state = os.environ.get("BRIDGE_STATE_DIR")
    if not state and os.environ.get("QUEUE_PATH"):
        state = os.path.dirname(os.path.abspath(os.environ["QUEUE_PATH"]))
    if not state:
        state = os.path.dirname(os.path.abspath(replied_path))
    return os.path.join(state, "send-attempts.jsonl")

def _read_attempts(replied_path, for_id):
    rows = []
    paths = [_attempts_path(replied_path)]
    legacy = os.path.join(os.path.dirname(os.path.abspath(replied_path)),
                          "send-attempts.jsonl")
    if os.path.abspath(legacy) != os.path.abspath(paths[0]):
        paths.insert(0, legacy)
    seen = set()
    for path in paths:
      try:
        fh = open(path)
      except OSError:
        continue
      with fh:
        for line in fh:
            if not line.strip():
                continue
            try:
                r = json.loads(line)
            except Exception:
                # Torn tail for this id: the lost record may have been
                # dispatching/ambiguous; never revive the final.
                if f'"for": {for_id}' in line or f'"for":"{for_id}"' in line \
                        or f'"for": "{for_id}"' in line:
                    rows.append({"for": for_id, "state": "ambiguous_held",
                                 "phase": "torn_attempt_log", "ts": 0})
                continue
            if isinstance(r, dict) and str(r.get("for")) == str(for_id):
                rows.append(r)
    return rows

ATTEMPT_DEADLINE_SECONDS = 180
ACCESS_COOLDOWN_SECONDS = 30
ACCESS_BACKOFF = (30, 60, 120, 300, 900, 3600)
RETRYABLE_BACKOFF = (5, 15, 60, 300, 900, 3600)
FAILED_CAP = 3

def _record_attempt(replied_path, for_id, state, attempt_id=None,
                    phase=None, error_code=None, retry_after=None,
                    next_retry=None, deadline=None,
                    intro_message_id=None, error_kind=None,
                    resolution=None, now=None, **extra):
    """Backward-compatible attempt record: old readers see for/ts/
    state; new fields carry attempt_id/phase/error/retry/owner/
    deadline/intro so a dead or held attempt can be recovered
    without guessing."""
    ts = _now() if now is None else float(now)
    rec = {"for": for_id, "ts": ts, "state": state,
           "attempt_id": attempt_id, "phase": phase,
           "error_code": error_code, "retry_after": retry_after,
           "next_retry": next_retry, "owner_pid": os.getpid(),
           "deadline": deadline,
           "intro_message_id": intro_message_id}
    if error_kind is not None:
        rec["error_kind"] = error_kind
    if resolution is not None:
        rec["resolution"] = resolution
    rec.update(extra)
    path = _attempts_path(replied_path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "a+") as f:
        try:
            f.seek(0, os.SEEK_END)
            if f.tell() > 0:
                f.seek(f.tell() - 1)
                if f.read(1) != "\n":
                    f.write("\n")
        except Exception:
            pass
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        f.flush(); os.fsync(f.fileno())
    return rec

def _failed_count(attempts):
    return sum(1 for r in attempts if r.get("state") == "failed")

def _effective_attempt_state(rec, now=None):
    if not rec:
        return None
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

def _prior_intro_id(attempts):
    for rec in reversed(attempts or []):
        if rec.get("intro_message_id") is not None:
            return rec.get("intro_message_id")
    return None

def _prior_voice_fallback(attempts):
    for rec in reversed(attempts or []):
        if rec.get("state") in ("held_access", "rate_limited",
                                "failed", "failed_retryable",
                                "resolved_not_sent"):
            return bool(rec.get("voice_fallback"))
        if rec.get("state") in ("sent", "failed-terminal"):
            return False
    return False

def _classify_final_outcome(out, attempts, now=None):
    """400/404 count toward cap 3; 401/403/credential held_access
    with cooldown, never count/lock; 429 rate_limited exact
    retry_after, never counts; pre-dispatch network
    failed_retryable with backoff; ambiguous/5xx ambiguous_held
    with zero automatic retries."""
    now = _now() if now is None else float(now)
    if out.get("ok"):
        return {"state": "sent", "phase": "response",
                "error_code": None, "retry_after": None,
                "next_retry": None, "error_kind": None}
    code = out.get("error_code")
    transport = out.get("_transport") or {}
    kind = transport.get("kind")
    phase = transport.get("phase") or "response"
    desc = str(out.get("description") or "").lower()
    permanent = (code == 401 or "bot was blocked by the user" in desc
                 or "bot can't initiate conversation" in desc
                 or "user is deactivated" in desc)
    if permanent:
        # Definitive, non-transient rejection: retrying can never
        # succeed and must not wake the model forever (1.9.24).
        return {"state": "failed-terminal", "phase": phase,
                "error_code": code, "retry_after": None,
                "next_retry": None, "error_kind": kind or "http"}
    if kind == "credential" or code in (401, 403):
        prior = sum(1 for r in attempts
                    if r.get("state") == "held_access")
        if prior >= 20:
            return {"state": "failed-terminal", "phase": phase,
                    "error_code": code, "retry_after": None,
                    "next_retry": None,
                    "error_kind": (kind or "http") + ":held_access_exhausted"}
        wait = ACCESS_BACKOFF[min(prior, len(ACCESS_BACKOFF) - 1)]
        return {"state": "held_access", "phase": phase,
                "error_code": code,
                "retry_after": wait,
                "next_retry": now + wait,
                "error_kind": kind or "http"}
    if code == 429:
        ra = _retry_after_of(out)
        if ra is None:
            ra = 5.0
        return {"state": "rate_limited", "phase": phase,
                "error_code": 429, "retry_after": ra,
                "next_retry": now + ra, "error_kind": kind or "http"}
    if transport.get("ambiguous") or (code is not None and code >= 500):
        return {"state": "ambiguous_held", "phase": phase,
                "error_code": code, "retry_after": None,
                "next_retry": None, "error_kind": kind or "http"}
    if phase == "pre_dispatch":
        prior = sum(1 for r in attempts
                    if r.get("state") == "failed_retryable")
        wait = RETRYABLE_BACKOFF[min(prior, len(RETRYABLE_BACKOFF) - 1)]
        return {"state": "failed_retryable", "phase": phase,
                "error_code": code, "retry_after": wait,
                "next_retry": now + wait,
                "error_kind": kind or "network"}
    fails = _failed_count(attempts) + 1
    if fails >= FAILED_CAP:
        return {"state": "failed-terminal", "phase": phase,
                "error_code": code, "retry_after": None,
                "next_retry": None, "error_kind": kind or "http"}
    return {"state": "failed", "phase": phase, "error_code": code,
            "retry_after": 5, "next_retry": now + 5,
            "error_kind": kind or "http"}

def _resolve_final(replied_path, for_id, resolution):
    """Manual resolution of an ambiguous final, exact --for only.
    confirmed-sent: 0 sends, terminal. confirmed-not-sent: exactly
    one new attempt granted. abandon: failed-terminal."""
    if resolution not in ("confirmed-sent", "confirmed-not-sent",
                          "abandon"):
        return {"ok": False, "for": for_id,
                "error": "resolution must be confirmed-sent, "
                         "confirmed-not-sent or abandon"}
    if not for_id:
        return {"ok": False, "error": "resolve-final needs --for <id>"}
    parent = os.path.dirname(os.path.abspath(replied_path))
    os.makedirs(parent, exist_ok=True)
    now = _now()
    with open(replied_path + ".lock", "a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        done, through = _replied_done(replied_path)
        if _is_done(for_id, done, through):
            return {"ok": True, "duplicate": True, "for": for_id,
                    "resolution": resolution}
        attempts = _read_attempts(replied_path, for_id)
        latest = attempts[-1] if attempts else None
        effective = _effective_attempt_state(latest, now)
        if effective != "ambiguous_held":
            return {"ok": False, "for": for_id,
                    "state": effective,
                    "error": "no ambiguous final for that exact --for; "
                             "nothing resolved, nothing sent"}
        intro_id = _prior_intro_id(attempts)
        if resolution == "confirmed-sent":
            _record_attempt(replied_path, for_id, "sent",
                            attempt_id=latest.get("attempt_id"),
                            phase="resolution", resolution=resolution,
                            intro_message_id=intro_id, now=now)
            result = {"ok": True, "for": for_id, "state": "sent",
                      "resolution": resolution, "sent_count": 0}
        elif resolution == "confirmed-not-sent":
            _record_attempt(replied_path, for_id, "resolved_not_sent",
                            attempt_id=latest.get("attempt_id"),
                            phase="resolution", resolution=resolution,
                            intro_message_id=intro_id, now=now,
                            voice_fallback=_prior_voice_fallback(attempts))
            result = {"ok": True, "for": for_id,
                      "state": "resolved_not_sent",
                      "resolution": resolution,
                      "granted_attempts": 1}
        else:
            _record_attempt(replied_path, for_id, "failed-terminal",
                            attempt_id=latest.get("attempt_id"),
                            phase="resolution", resolution=resolution,
                            intro_message_id=intro_id, now=now)
            result = {"ok": True, "for": for_id,
                      "state": "failed-terminal",
                      "resolution": resolution, "sent_count": 0}
    if resolution == "confirmed-sent":
        _record_replied(replied_path, for_id,
                        "resolution-confirmed-sent")
    return result

HERE = os.path.dirname(os.path.abspath(__file__))

def _mana_dir():
    cands = [os.environ.get("BRIDGE_TTS_MANA_DIR"),
             os.path.join(HERE, "state", "tts", "tiny-ava"),
             os.path.join(HERE, "..", "state", "tts", "tiny-ava")]
    for c in cands:
        if c and os.path.isfile(os.path.join(c, "tiny-ava-v2.onnx")):
            return c
    return None

def _mana_wav(text):
    """Mana (tiny-ava v2 voice 2, real studio FA female, CC BY 4.0,
    Powered by tiny-ava (Mehdi Allahyari / OncillaAI)) local synthesis.
    Persian G2P (persian-g2p-tiny, MIT) + tiny-ava ONNX, fully offline.
    Returns wav bytes (24kHz mono). Raises on failure."""
    import re as _re
    base = _mana_dir()
    if not base:
        raise RuntimeError("mana model not found (state/tts/tiny-ava)")
    try:
        import numpy as _np, onnxruntime as _ort
    except ImportError:
        # Re-exec this file under .venv-tts (has onnxruntime) in hidden mode.
        for cand in (os.path.join(HERE, ".venv-tts", "bin", "python"),
                     os.path.join(HERE, "..", ".venv-tts", "bin", "python")):
            if os.path.isfile(cand):
                r = subprocess.run([cand, os.path.abspath(__file__), "--mana-synth"],
                                   input=text.encode(), capture_output=True, timeout=180)
                if r.returncode == 0 and len(r.stdout) > 44:
                    return r.stdout
                raise RuntimeError("mana synth failed: " + _safe_error(r.stderr.decode("utf-8","replace")[-200:],200))
        raise RuntimeError("onnxruntime not available (.venv-tts)")
    meta = json.load(open(os.path.join(base, "tiny-ava-v2.json")))
    sym = {s: i for i, s in enumerate(meta["symbols"])}
    phones = set(meta["symbols"][17:]); vowels = set(meta["symbols"][46:])
    char_map = {"ي": "ی", "ى": "ی", "ك": "ک", "ة": "ه", "ۀ": "ه", "أ": "ا",
                "إ": "ا", "ٱ": "ا", "ـ": "", "​": "", "‍": "", "﻿": "",
                " ": " ", "،": ",", "؟": "?", "؛": ";", "«": '"', "»": '"'}
    s = "".join(char_map.get(c, c) for c in text)
    s = _re.sub(r"[ً-ٍْ-ٰٟ]", "", s)
    s = _re.sub(r"\s+", " ", s).strip()
    if s and s[-1] not in ".!?…,;:":
        s += "."
    enc = _ort.InferenceSession(os.path.join(base, "g2p", "g2p_encoder.onnx"),
                                providers=["CPUExecutionProvider"])
    dec = _ort.InferenceSession(os.path.join(base, "g2p", "g2p_decoder.onnx"),
                                providers=["CPUExecutionProvider"])
    repr1 = {"a": "a", "A": "ɑ", "e": "e", "o": "o", "i": "i", "u": "u",
             "p": "p", "b": "b", "t": "t", "d": "d", "k": "k", "g": "ɡ",
             "q": "q", "?": "ʔ", "f": "f", "v": "v", "s": "s", "z": "z",
             "S": "ʃ", "Z": "ʒ", ";": "ʒ", "x": "x", "h": "h", "C": "tʃ",
             "j": "dʒ", "m": "m", "n": "n", "l": "l", "r": "r", "y": "j"}
    def g2p(clause):
        ids = _np.array([[b + 3 for b in clause.encode()] + [1]], dtype=_np.int64)
        attn = _np.ones_like(ids)
        hidden = enc.run(None, {"input_ids": ids, "attention_mask": attn})[0]
        dec_ids = [0]
        for _ in range(256):
            logits = dec.run(None, {
                "decoder_input_ids": _np.array([dec_ids], dtype=_np.int64),
                "encoder_hidden_states": hidden,
                "encoder_attention_mask": attn})[0]
            best = int(_np.argmax(logits[0, -1]))
            if best == 1:
                break
            dec_ids.append(best)
        return bytes(i - 3 for i in dec_ids[1:] if 3 <= i <= 258).decode("utf-8", "ignore").strip()
    def words_of(repr_text):
        out = []
        for raw in repr_text.split():
            m = _re.match(r"^(.*?)-(ye|e)$", raw)
            stem = (m.group(1) if m and m.group(1) else raw).replace("-", "")
            ez = m.group(2) if m and m.group(1) else ""
            if len(stem) >= 2 and stem[0] == "?" and stem[1] in "aAeoiu":
                stem = stem[1:]
            ph, i = [], 0
            while i < len(stem):
                if stem[i:i+2] == "zh":
                    ph.append(["ʒ", 0]); i += 2; continue
                ipa = repr1.get(stem[i])
                if ipa:
                    ph.append([ipa, 0])
                i += 1
            for j in range(len(ph) - 1, -1, -1):
                if ph[j][0] in vowels:
                    ph[j][1] = 1; break
            for ch in ez:
                ipa = repr1.get(ch)
                if ipa:
                    ph.append([ipa, 2 if ipa in vowels else 0])
            if ph:
                out.append(ph)
        return out
    # Split long text into clauses so G2P/TTS stay in range.
    clauses = [c.strip() for c in _re.split(r"(?<=[.!?…])\s+", s) if c.strip()] or [s]
    chunks = []
    for clause in clauses:
        while len(clause) > 160:
            cut = clause.rfind("،", 0, 160)
            if cut < 40:
                cut = clause.rfind(" ", 0, 160)
            if cut < 40:
                break
            chunks.append(clause[:cut + 1]); clause = clause[cut + 1:].strip()
        if clause:
            chunks.append(clause)
    tts = _ort.InferenceSession(os.path.join(base, "tiny-ava-v2.onnx"),
                                providers=["CPUExecutionProvider"])
    audios = []
    for clause in chunks:
        toks, stress = [sym["<bos>"]], [0]
        for piece in _re.split(r"([,.!?;:…])", clause):
            piece = piece.strip()
            if not piece:
                continue
            if piece in ",.!?;:…" and piece in sym:
                if toks[-1] != sym[piece]:
                    toks.append(sym[piece]); stress.append(0)
                continue
            fa = "".join(c for c in piece if "؀" <= c <= "ۿ" or c in " ‌")
            if not fa.strip():
                continue
            for w in words_of(g2p(fa.strip())):
                if meta["symbols"][toks[-1]] in phones:
                    toks.append(sym["<sp>"]); stress.append(0)
                for ph, lvl in w:
                    toks.append(sym.get(ph, sym["<unk>"]))
                    stress.append(lvl if ph in phones else 0)
        toks.append(sym["<eos>"]); stress.append(0)
        if not any(meta["symbols"][t] in phones for t in toks):
            continue
        audio = tts.run(None, {
            "tokens": _np.array([toks], dtype=_np.int64),
            "stress": _np.array([stress], dtype=_np.int64),
            "voice": _np.array([2], dtype=_np.int64),
            "speed": _np.array([1.0], dtype=_np.float32),
            "pitch_shift": _np.array([0.0], dtype=_np.float32),
            "pitch_range": _np.array([1.05], dtype=_np.float32)})[0]
        audios.append(_np.asarray(audio).reshape(-1).astype(_np.float32))
        audios.append(_np.zeros(2400, dtype=_np.float32))
    if not audios:
        raise RuntimeError("mana produced no audio")
    wav = _np.concatenate(audios)
    peak = float(_np.max(_np.abs(wav))) or 1.0
    if peak > 0.99:
        wav = wav / peak * 0.99
    import io, wave as _wave
    buf = io.BytesIO()
    with _wave.open(buf, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(24000)
        w.writeframes((wav * 32767).astype(_np.int16).tobytes())
    return buf.getvalue()


VOICE_FALLBACK_STATUS = "⏳ سقف صدای جمینی پر شده؛ با صدای پشتیبان مانا جواب می‌دهم…"
_GEMINI_STYLE_COMMON = (
    "فارسی محاوره‌ای تهرانیِ روان، گرم، طبیعی و احساسی بخون؛ نه کتابی و "
    "رسمی و نه رباتی. تلفظ همه واژه‌ها و تکیه جمله‌ها دقیقاً تهرانی و درست "
    "باشد و هیچ لهجه خارجی، عربی یا انگلیسی نداشته باش. احساس متن ــ شادی "
    "و خنده، غم، عشق و محبت، نگرانی، شیطنت، خستگی، هیجان یا آرامش ــ را "
    "در لحن و مکث‌ها نشان بده. واژه «چَشم» را خودمونی تهرانی با فتحه روی "
    "چ بخون، نه «چِشم» کتابی. ")
# Configurable synthesis style (1.7.0): BRIDGE_GEMINI_STYLE selects a preset
# (aoede-female / leda-young-female / puck-dashmashti / neutral) or carries a
# custom style instruction. Unset = preset follows BRIDGE_GEMINI_VOICE, so
# Puck alone gives the male داش‌مشتی style and Aoede/Leda stay female.
_GEMINI_STYLES = {
    "aoede-female": "این متن را مثل یک دختر ایرانی، با " + _GEMINI_STYLE_COMMON +
        "Speak as an Iranian woman in fluent colloquial Tehrani Persian.\n",
    "leda-young-female": "این متن را مثل یک دختر جوان ایرانی، با صدای نرم‌تر و "
        "شاداب‌تر، با " + _GEMINI_STYLE_COMMON +
        "Speak as a young Iranian woman in fluent colloquial Tehrani Persian.\n",
    "puck-dashmashti": "این متن را مثل یک مرد ایرانی داش‌مشتیِ تهرانی بخون؛ "
        "رفیقانه، گرم، بامرام و خودمونی، با " + _GEMINI_STYLE_COMMON +
        "لاتیِ اغراق‌آمیز و کاریکاتوری نباش و ادای کسی را درنیار. "
        "Speak as a warm, loyal Tehrani Iranian man (dash-mashti), never a caricature.\n",
    "neutral": "این متن را با " + _GEMINI_STYLE_COMMON,
}
_GEMINI_STYLE = _GEMINI_STYLES["aoede-female"]

def _bridge_config_value(key):
    """Read one non-secret voice key from config.env (1.8.1).

    The hook sources config.env, but a send invoked without that env
    used to fall back to the female Aoede default on a male (Puck)
    install. Env wins; config.env beside the script / in BRIDGE_DIR
    is the persisted choice. Only voice/style keys are read."""
    if key not in ("BRIDGE_GEMINI_VOICE", "BRIDGE_GEMINI_STYLE",
                   "BRIDGE_VOICE_REPLY"):
        return ""
    cands = []
    bd = os.environ.get("BRIDGE_DIR", "").strip()
    if bd:
        cands.append(os.path.join(bd, "config.env"))
    here = os.path.dirname(os.path.abspath(__file__))
    cands += [os.path.join(here, "config.env"),
              os.path.join(here, "..", "config.env")]
    for cand in cands:
        try:
            for line in open(cand, encoding="utf-8", errors="replace"):
                line = line.strip()
                if line.startswith("export "):
                    line = line[7:].strip()
                if line.startswith(key + "="):
                    return line[len(key) + 1:].strip().strip('"').strip("'")
        except Exception:
            continue
    return ""

def _gemini_voice():
    return (os.environ.get("BRIDGE_GEMINI_VOICE", "").strip()
            or _bridge_config_value("BRIDGE_GEMINI_VOICE") or "Aoede")

def _voice_is_male():
    return _gemini_voice().strip().lower() == "puck"


def _gemini_style(voice=None, extra=None):
    """Synthesis instruction only (1.9.10): the whole block is a
    do-not-read director's note; the transcript follows the final
    marker. Before 1.9.10 the requested-tone block was appended
    AFTER "فقط متن زیر را بخون" so Gemini read «دستور لحن خاص
    کاربر…» aloud at the start of the voice."""
    raw = (os.environ.get("BRIDGE_GEMINI_STYLE") or _bridge_config_value("BRIDGE_GEMINI_STYLE") or "").strip()
    if raw:
        base = _GEMINI_STYLES[raw] if raw in _GEMINI_STYLES else raw.rstrip() + "\n"
    else:
        v = (voice or _gemini_voice() or "").strip()
        if v.lower() == "puck":
            base = _GEMINI_STYLES["puck-dashmashti"]
        elif v.lower() == "leda":
            base = _GEMINI_STYLES["leda-young-female"]
        else:
            base = _GEMINI_STYLES["aoede-female"]
    head = ("[دستور اجرا — این بخش را اصلاً نخوان و تکرار نکن؛ "
            "فقط راهنمای لحن است و جزو متن گفتار نیست]\n")
    if extra:
        # Owner-requested tone for THIS voice wins over the preset.
        base += (f"لحن همین ویس: {extra}. دقیقاً با همین لحن بخون و "
                 "عادی حرف نزن. این لحن را فقط اجرا کن؛ اسمش را نگو و "
                 "دستورش را نخوان.\n")
    return (head + base.rstrip() + "\n[پایان دستور اجرا — فقط متن "
            "بعد از این خط را بخون و هیچ کلمه‌ای از دستور بالا را "
            "به زبان نیار]\n")

def _spoken_text(text):
    """Lexical fixes for ALL engines (Gemini/Mana/Edge/Ganji):
    ویس/متن suffix forms and standalone چشم (1.5.3: چَشم, Tehrani)."""
    s = text
    s = re.sub(r"(?<![\w‌])چشم(?=(?:م|ت|ش|مون|تون|شون)?(?![\w‌]))", "چَشم", s)
    s = re.sub(r"ویس‌?تون", "پیام صوتیتون", s)
    s = re.sub(r"ویس‌?شون", "پیام صوتیشون", s)
    s = re.sub(r"ویس‌?مون", "پیام صوتیمون", s)
    s = re.sub(r"ویس‌?ش", "پیام صوتیش", s)
    s = re.sub(r"ویس‌?ت", "پیام صوتیت", s)
    s = re.sub(r"ویس‌?م", "پیام صوتیم", s)
    s = re.sub(r"ویس‌?ها", "پیام‌های صوتی", s)
    s = re.sub(r"\bویس\b", "پیام صوتی", s)
    s = re.sub(r"متن‌?تون", "نوشته‌تون", s)
    s = re.sub(r"متن‌?شون", "نوشته‌شون", s)
    s = re.sub(r"متن‌?مون", "نوشته‌مون", s)
    s = re.sub(r"متن‌?ش", "نوشته‌ش", s)
    s = re.sub(r"متن‌?ت", "نوشته‌ت", s)
    s = re.sub(r"متن‌?م", "نوشته‌م", s)
    s = re.sub(r"\bمتنیه\b", "نوشتاریه", s)
    s = re.sub(r"\bمتنی\b", "نوشتاری", s)
    s = re.sub(r"\bمتن\b", "نوشته", s)
    return s


def _gemini_connectors():
    raw = os.environ.get("BRIDGE_GEMINI_CONNECTORS",
        "custom.gemini-tts,custom.gemini-tts-2,custom.gemini-tts-3")
    out = []
    for c in raw.split(","):
        c = c.strip()
        if c and re.fullmatch(r"custom\.[A-Za-z0-9_.-]+", c) and c not in out:
            out.append(c)
    return out

def _gemini_quota_path():
    return os.path.join(HERE, "state", "tts", "gemini-quota.json")

def _quota_today():
    """Quota day in Asia/Tehran (documented; Google resets on its own
    schedule, Tehran day is the conservative local boundary)."""
    try:
        import datetime as _dt
        from zoneinfo import ZoneInfo
        return _dt.datetime.now(ZoneInfo("Asia/Tehran")).date().isoformat()
    except Exception:
        import datetime as _dt
        tz = _dt.timezone(_dt.timedelta(hours=3, minutes=30))
        return _dt.datetime.now(tz).date().isoformat()

def _quota_read():
    try:
        data = json.load(open(_gemini_quota_path()))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}

def _gemini_exhausted(conn):
    rec = _quota_read().get(conn)
    if isinstance(rec, dict):
        if rec.get("until"):
            return time.time() < float(rec["until"])
        return rec.get("date") == _quota_today()
    return rec == _quota_today()

def _gemini_mark_exhausted(conn, reason="quota", cooldown=None):
    path = _gemini_quota_path()
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path + ".lock", "a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            data = _quota_read()
            rec = {"date": _quota_today(), "reason": reason}
            if cooldown:
                # Transient 429 (per-minute limit): short cooldown only,
                # never a whole-day ban (proven 2026-12-29: all three
                # keys answered 200 minutes after a 429 day-mark).
                rec["until"] = time.time() + max(30, min(100000, cooldown))
            data[conn] = rec
            tmp = path + ".tmp." + str(os.getpid())
            with open(tmp, "w") as f:
                json.dump(data, f)
            os.replace(tmp, path)
    except Exception:
        pass

def _gemini_429_cooldown(body):
    """None = daily quota (day mark); seconds = transient limit."""
    low = (body or "").lower()
    # Google states the real reset (daily free tier: 10/day/key,
    # retryDelay to midnight Pacific ~11:30 Tehran) - honour it
    # instead of banning the key until Tehran midnight.
    m = re.search(r'"retrydelay":\s*"([0-9.]+)s"', low)
    if m:
        return float(m.group(1)) + 5
    m = re.search(r"retry in ([0-9.]+)s", low)
    if m:
        return float(m.group(1)) + 5
    if "perday" in low or "per day" in low or "daily" in low:
        return None
    return 120

def _gemini_wav(text, conn, style_extra=None):
    """Gemini Aoede female (1.3.0) via a Secure-Vault connector surrogate.
    The key never appears in code/env/log; dynamic_credentials attaches an
    hsurr: surrogate swapped only for generativelanguage.googleapis.com."""
    import base64 as _b64, sys as _sys
    if "/opt/muse/skills/custom-connector-setup/bin" not in _sys.path:
        _sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
    from dynamic_credentials import add_surrogate_to_request, read_json_response
    model = os.environ.get("BRIDGE_GEMINI_MODEL", "gemini-3.1-flash-tts-preview")
    voice = _gemini_voice()
    payload = {"contents": [{"parts": [{"text": _gemini_style(voice, style_extra) + _spoken_text(text)}]}],
        "generationConfig": {"responseModalities": ["AUDIO"],
            "speechConfig": {"voiceConfig": {"prebuiltVoiceConfig": {"voiceName": voice}}}}}
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
    req = urllib.request.Request(url, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    add_surrogate_to_request(req, conn, allowed_hosts=["generativelanguage.googleapis.com"])
    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a):
            raise RuntimeError("redirect refused")
    try:
        with urllib.request.build_opener(_NoRedirect()).open(req, timeout=45) as r:
            data = read_json_response(r)
    except urllib.error.HTTPError as e:
        if e.code == 429:
            try:
                _body = e.read().decode(errors="replace")[:4000]
            except Exception:
                _body = ""
            _gemini_mark_exhausted(conn, "quota",
                                   cooldown=_gemini_429_cooldown(_body))
        elif e.code in (401, 403):
            _gemini_mark_exhausted(conn, "bad_key")
        raise _GeminiError(conn, e.code)
    parts = data["candidates"][0]["content"]["parts"]
    inline = next(p.get("inlineData") or p.get("inline_data") for p in parts
                  if p.get("inlineData") or p.get("inline_data"))
    mime = inline.get("mimeType") or inline.get("mime_type") or ""
    pcm = _b64.b64decode(inline["data"])
    if mime.startswith("audio/wav") or pcm[:4] == b"RIFF":
        return pcm
    rate = 24000
    for tok in mime.replace(";", " ").split():
        if tok.startswith("rate="):
            try: rate = int(tok[5:])
            except Exception: pass
    import io, wave as _wave
    buf = io.BytesIO()
    with _wave.open(buf, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(rate)
        w.writeframes(pcm)
    return buf.getvalue()

def _wav_to_ogg(wav_bytes):
    import shutil as _sh, tempfile as _tf
    if not _sh.which("ffmpeg"):
        raise RuntimeError("ffmpeg required for ogg/opus voice")
    with _tf.TemporaryDirectory() as _td:
        _wav = os.path.join(_td, "v.wav"); _ogg = os.path.join(_td, "v.ogg")
        open(_wav, "wb").write(wav_bytes)
        _r = subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", _wav,
            "-codec:a", "libopus", "-b:a", "32k", _ogg],
            capture_output=True, timeout=60)
        if _r.returncode == 0 and os.path.isfile(_ogg) and os.path.getsize(_ogg) > 0:
            return open(_ogg, "rb").read()
    raise RuntimeError("ffmpeg ogg conversion failed")

def synthesize_voice(text, on_fallback_notice=None, notice_state=None,
                     style_extra=None):
    """Persian TTS -> ogg/opus (1.3.1). Default: Gemini female
    (BRIDGE_GEMINI_VOICE, default Aoede; Leda = younger female),
    rotating deduped Secure-Vault keys; 429/bad-key marks that key
    for today (Asia/Tehran) and it is not retried. The fallback
    notice fires ONCE per reply (notice_state shared across the
    1.2.6 retry): quota wording only when every key is quota/
    exhausted, otherwise neutral. ffmpeg conversion happens after a
    key succeeds, outside the key loop, so a conversion failure
    never burns the remaining keys. Mana local fallback next (with
    its own notice before Ganji), Piper Ganji last. All engines get
    _spoken_text. Raises on total failure."""
    import shutil as _sh, tempfile as _tf
    if notice_state is None:
        notice_state = {}
    def _notice(key, msg):
        if notice_state.get(key):
            return
        notice_state[key] = True
        if on_fallback_notice is not None:
            try:
                if on_fallback_notice(msg) is not False:
                    notice_state["shown_at"] = time.time()
            except TypeError:
                try:
                    on_fallback_notice()
                except Exception:
                    pass
            except Exception:
                pass
    engine = os.environ.get("BRIDGE_TTS_ENGINE", "gemini")
    if engine == "gemini":
        conns = _gemini_connectors()
        failures = []
        wav = None
        for conn in conns:
            if _gemini_exhausted(conn):
                failures.append("quota")
                continue
            try:
                wav = _gemini_wav(text, conn, style_extra)
                break
            except _GeminiError as e:
                failures.append("quota" if e.is_quota else
                                "bad_key" if e.is_bad_key else "error")
                continue
            except Exception:
                failures.append("error")
                continue
        if wav is not None:
            return _wav_to_ogg(wav)  # outside loop: no key burn
        if conns and failures and all(f == "quota" for f in failures):
            _notice("gemini", VOICE_GANJI_MALE_STATUS if _voice_is_male() else VOICE_QUOTA_STATUS)
        elif conns:
            _notice("gemini", VOICE_GANJI_MALE_STATUS if _voice_is_male() else VOICE_NEUTRAL_STATUS)
        engine = "mana"
    if engine == "mana" and _voice_is_male():
        # Mana is a female voice; a male (Puck) install must never
        # fall back to it (1.8.1). Ganji (male) is the fallback.
        _notice("ganji", VOICE_GANJI_MALE_STATUS)
        engine = "ganji"
    if engine == "mana":
        try:
            return _wav_to_ogg(_mana_wav(_spoken_text(text)))
        except Exception:
            _notice("ganji", VOICE_GANJI_STATUS)
            pass  # Piper Ganji offline fallback
    _py = None
    for _c in (os.path.join(HERE, ".venv-tts", "bin", "python"),
               os.path.join(HERE, "..", ".venv-tts", "bin", "python")):
        if os.path.isfile(_c):
            _py = _c; break
    if engine == "edge" and _py and _sh.which("ffmpeg"):
        try:
            with _tf.TemporaryDirectory() as _td:
                _mp3 = os.path.join(_td, "v.mp3"); _ogg = os.path.join(_td, "v.ogg")
                _r = subprocess.run([_py, "-m", "edge_tts", "--voice",
                    os.environ.get("BRIDGE_TTS_VOICE", "fa-IR-FaridNeural"),
                    "--rate="+os.environ.get("BRIDGE_TTS_RATE", "-5%"),
                    "--pitch="+os.environ.get("BRIDGE_TTS_PITCH", "-2Hz"),
                    "--text", _spoken_text(text), "--write-media", _mp3],
                    capture_output=True, timeout=90)
                if _r.returncode == 0 and os.path.isfile(_mp3) and os.path.getsize(_mp3) > 0:
                    _r = subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", _mp3,
                        "-codec:a", "libopus", "-b:a", "32k", _ogg],
                        capture_output=True, timeout=60)
                    if _r.returncode == 0 and os.path.isfile(_ogg) and os.path.getsize(_ogg) > 0:
                        return open(_ogg, "rb").read()
        except Exception:
            pass
    import shutil, tempfile
    model = os.environ.get("BRIDGE_TTS_MODEL")
    if not model:
        for cand in (os.path.join(HERE, "state", "tts", "fa_IR-ganji-medium.onnx"),
                     os.path.join(HERE, "..", "state", "tts", "fa_IR-ganji-medium.onnx")):
            if os.path.isfile(cand):
                model = cand; break
    if not model or not os.path.isfile(model):
        raise RuntimeError("TTS model not found (BRIDGE_TTS_MODEL / state/tts)")
    piper_py = _py or sys.executable
    if not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg required for ogg/opus voice")
    with tempfile.TemporaryDirectory() as td:
        wav = os.path.join(td, "voice.wav"); ogg = os.path.join(td, "voice.ogg")
        r = subprocess.run([piper_py, "-m", "piper", "-m", model, "-f", wav],
                           input=_spoken_text(text).encode(),
                           capture_output=True, timeout=120)
        if r.returncode != 0 or not os.path.isfile(wav):
            raise RuntimeError("piper failed: " + _safe_error(r.stderr.decode("utf-8", "replace")[-200:], 200))
        r = subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", wav,
                            "-codec:a", "libopus", "-b:a", "32k", ogg],
                           capture_output=True, timeout=60)
        if r.returncode != 0 or not os.path.isfile(ogg) or os.path.getsize(ogg) == 0:
            raise RuntimeError("ffmpeg failed: " + _safe_error(r.stderr.decode("utf-8", "replace")[-200:], 200))
        return open(ogg, "rb").read()

def _wait_fallback_notice(notice_state):
    """1.9.3: hold the final send until the fallback notice has been
    visible VOICE_NOTICE_MIN_SECONDS (env override, clamped 0..10).
    Root cause of the invisible quota notice: the status was edited
    and then deleted by _sweep_orphans a moment later when Mana
    synthesis finished fast, so the owner never saw it."""
    try:
        shown = float((notice_state or {}).get("shown_at") or 0)
    except Exception:
        shown = 0
    if not shown:
        return 0.0
    try:
        dwell = float(os.environ.get("BRIDGE_VOICE_NOTICE_MIN_SECONDS",
                                     VOICE_NOTICE_MIN_SECONDS))
    except Exception:
        dwell = VOICE_NOTICE_MIN_SECONDS
    dwell = max(0.0, min(10.0, dwell))
    left = shown + dwell - time.time()
    if left > 0:
        time.sleep(left)
        return left
    return 0.0

def _edit_live_status(chat_id, for_id, text):
    """Edit (or recreate) this message's live-status bubble (1.2.6).
    Never resurrects a replied id and never overwrites a newer
    message's bubble. Returns True when Telegram accepted it."""
    if _for_replied(for_id):
        _sweep_orphans(chat_id, for_id)
        return False
    try:
        info = json.load(open(STATUS_PATH))
    except Exception:
        info = None
    try:
        if info is not None:
            _cur = str(info.get("for_message_id"))
            if _cur != str(for_id) and _cur.isdigit() and str(for_id).isdigit() and int(_cur) > int(for_id):
                return False  # newer message's bubble: never overwrite
            out = call("editMessageText",
                       {"chat_id": chat_id,
                        "message_id": info["status_message_id"],
                        "text": text,
                        "reply_markup": STATUS_CANCEL_MARKUP})
            if not out.get("ok"):
                # 1.9.19 (P2-4): the 1.9.3 changelog promised a fresh
                # bubble with the same text + glass cancel when the
                # edit fails because the bubble is gone; that was
                # never implemented and STATUS_CANCEL_MARKUP sat
                # unused. Recreate only on a definite not-found (a
                # "message is not modified" or a network ambiguity
                # must never spawn a second bubble), and only while
                # the status file still points at that same dead
                # bubble for this same message.
                desc = str(out.get("description") or "").lower()
                if not any(k in desc for k in (
                        "message to edit not found", "message_id_invalid",
                        "message not found", "message can't be edited",
                        "message can not be edited")):
                    return False
                try:
                    cur = json.load(open(STATUS_PATH))
                except Exception:
                    cur = None
                if (cur is not None
                        and str(cur.get("for_message_id")) == str(for_id)
                        and cur.get("status_message_id")
                        != info.get("status_message_id")):
                    return False  # someone already recreated it
                if (cur is not None
                        and str(cur.get("for_message_id")).isdigit()
                        and str(for_id).isdigit()
                        and int(cur["for_message_id"]) > int(for_id)):
                    return False  # newer message's bubble now
                out = call("sendMessage",
                           {"chat_id": chat_id, "text": text,
                            "reply_markup": STATUS_CANCEL_MARKUP})
                if out.get("ok"):
                    parent = os.path.dirname(os.path.abspath(STATUS_PATH))
                    os.makedirs(parent, exist_ok=True)
                    tmp = f"{STATUS_PATH}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
                    with open(tmp, "w") as f:
                        json.dump(
                            {"chat_id": int(chat_id),
                             "status_message_id":
                                 (out.get("result") or {}).get("message_id"),
                             "for_message_id":
                                 int(for_id) if str(for_id).isdigit()
                                 else for_id}, f)
                    os.replace(tmp, STATUS_PATH)
        else:
            done, through = _replied_done(REPLIED_PATH)
            if _is_done(for_id, done, through) or (
                    str(for_id).isdigit() and (through > int(for_id) or any(
                        d.isdigit() and int(d) > int(for_id) for d in done))):
                return False
            out = call("sendMessage",
                       {"chat_id": chat_id, "text": text,
                        "reply_markup": STATUS_CANCEL_MARKUP})
            if out.get("ok"):
                parent = os.path.dirname(os.path.abspath(STATUS_PATH))
                os.makedirs(parent, exist_ok=True)
                tmp = f"{STATUS_PATH}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
                with open(tmp, "w") as f:
                    json.dump(
                        {"chat_id": int(chat_id),
                         "status_message_id":
                             (out.get("result") or {}).get("message_id"),
                         "for_message_id":
                             int(for_id) if str(for_id).isdigit()
                             else for_id}, f)
                os.replace(tmp, STATUS_PATH)
        if out.get("ok"):
            if _for_replied(for_id):
                _sweep_orphans(chat_id, for_id)
                return False
            renew_typing(chat_id, for_id)
            try:
                call("sendChatAction",
                     {"chat_id": chat_id, "action": "typing"})
            except Exception:
                pass
            return True
    except Exception:
        return False
    return False

VOICE_RETRY_STATUS = "⏳ ساخت صدا شکست خورد؛ در حال ساخت مجددم…"

def synthesize_voice_with_retry(text, synth=None, on_first_failure=None,
                                notice_state=None):
    """1.2.6: exactly two synthesis attempts; notice_state is shared
    so fallback notices fire once, not per attempt (1.3.1)."""
    synth = synth or synthesize_voice
    if notice_state is None:
        notice_state = {}
    def _call():
        try:
            return synth(text, notice_state=notice_state)
        except TypeError:
            return synth(text)
    try:
        return _call()
    except Exception:
        if on_first_failure is not None:
            try:
                on_first_failure()
            except Exception:
                pass
        return _call()

MEDIA_METHODS={".jpg":("sendPhoto","photo"),".jpeg":("sendPhoto","photo"),".png":("sendPhoto","photo"),".webp":("sendPhoto","photo"),".mp4":("sendVideo","video"),".mov":("sendVideo","video"),".mkv":("sendVideo","video"),".mp3":("sendAudio","audio"),".m4a":("sendAudio","audio"),".wav":("sendAudio","audio"),".flac":("sendAudio","audio"),".ogg":("sendVoice","voice"),".oga":("sendVoice","voice"),".opus":("sendVoice","voice"),".gif":("sendAnimation","animation")}
MAX_SEND=50*1024*1024

KEYBOARD_MARKUP = json.dumps(
    {"keyboard": [[{"text": "🏓 پینگ"}, {"text": "📊 وضعیت"}],
                  [{"text": "🪙 مصرف توکن ها"}, {"text": "🛑 لغو"}]],
     "resize_keyboard": True, "is_persistent": True}, ensure_ascii=False)


# --- 1.7.0: inline buttons, edit/remove-buttons, outbox lock ---
def _validate_buttons(raw):
    """--buttons JSON: [[{"text":..,"callback_data":..}|{"text":..,"url":..}]]
    Returns (markup_json_or_None, error_or_None). Validated BEFORE any
    --for reservation so a bad keyboard never consumes exactly-once."""
    if raw is None:
        return None, None
    try:
        rows = json.loads(raw)
    except Exception:
        return None, "--buttons must be JSON rows of buttons"
    if not isinstance(rows, list) or not rows or len(rows) > 20:
        return None, "--buttons must be 1..20 rows"
    total = 0
    clean = []
    for row in rows:
        if not isinstance(row, list) or not row or len(row) > 8:
            return None, "each --buttons row must hold 1..8 buttons"
        crow = []
        for b in row:
            total += 1
            if total > 100 or not isinstance(b, dict):
                return None, "--buttons total must be <=100 button objects"
            text = str(b.get("text") or "").strip()
            if not text or len(text) > 64:
                return None, "button text must be 1..64 chars"
            has_cb = b.get("callback_data") is not None
            has_url = b.get("url") is not None
            if has_cb == has_url:
                return None, "each button needs exactly one of callback_data/url"
            if set(b) - {"text", "callback_data", "url"}:
                return None, "button keys allowed: text, callback_data, url"
            if has_cb:
                data = str(b["callback_data"])
                if not data or len(data.encode("utf-8")) > 64:
                    return None, "callback_data must be 1..64 bytes"
                crow.append({"text": text, "callback_data": data})
            else:
                url = str(b["url"])
                if not re.match(r"^(https?|tg)://", url) or len(url) > 2048:
                    return None, "button url must be http(s):// or tg://"
                crow.append({"text": text, "url": url})
        clean.append(crow)
    return json.dumps({"inline_keyboard": clean}, ensure_ascii=False), None

_SENSITIVE_NAME = re.compile(
    r"(^|[-_.])(env|credentials?|secrets?|tokens?|passwords?|passwd|"
    r"private[-_]?key|api[-_]?key|auth|session|cookies?|keystore|"
    r"id_(rsa|ed25519|ecdsa|dsa)|known_hosts)([-_.]|$)", re.I)
_SENSITIVE_EXT = {".pem", ".key", ".p12", ".pfx", ".keystore", ".jks"}
_SENSITIVE_DIRS = {".ssh", ".aws", ".gnupg", ".config"}

def _outbox_dir():
    env = os.environ.get("BRIDGE_OUTBOX_DIR")
    if env:
        return os.path.realpath(env)
    here = os.path.dirname(os.path.abspath(__file__))
    root = os.path.dirname(here) if os.path.basename(here) == "scripts" else here
    return os.path.realpath(os.path.join(root, "outbox"))

def _outbox_file(path):
    """Outbox path lock (1.7.0): only real files under outbox/ may be sent.
    Symlink escape is rejected by realpath containment; sensitive names are
    rejected even inside outbox. Returns (realpath, error)."""
    try:
        real = os.path.realpath(path)
    except Exception:
        return None, "file path is not resolvable"
    outbox = _outbox_dir()
    if os.path.commonpath([real, outbox]) != outbox or real == outbox:
        return None, f"file must live under outbox ({outbox}); copy it there first"
    parts = set(os.path.relpath(real, outbox).split(os.sep))
    name = os.path.basename(real)
    if (parts & _SENSITIVE_DIRS or _SENSITIVE_NAME.search(name)
            or os.path.splitext(name)[1].lower() in _SENSITIVE_EXT
            or name.startswith(".env")):
        return None, "sensitive file refused even inside outbox"
    if not os.path.isfile(real):
        return None, "not a regular file"
    return real, None

def _safe_filename(name):
    name = os.path.basename(str(name)).replace('"', "_").replace(
        "\r", "_").replace("\n", "_").strip()
    return name or "file.bin"

def _tg(method, params):
    return call(method, params)

def _tg_file(method, fields, field, filename, ctype, payload):
    try:
        url = api_url(method)
    except Exception as e:
        return _transport_dict(
            "credential", "pre_dispatch", False,
            f"{type(e).__name__}: {e}", error_code=None)
    boundary = uuid.uuid4().hex
    body = b""
    for name, value in fields.items():
        body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                 f'name="{name}"\r\n\r\n{value}\r\n').encode()
    body += (f"--{boundary}\r\nContent-Disposition: form-data; "
             f'name="{field}"; filename="{_safe_filename(filename)}"\r\n'
             f"Content-Type: {ctype}\r\n\r\n").encode()
    body += payload + f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(
        url, data=body, method="POST",
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
    return _execute_tg_request(req, method, 120)

def _allowed_chat(chat_id):
    allowed = os.environ.get("ALLOWED_USER_ID", "").strip()
    return bool(allowed) and str(chat_id) == allowed

def _paths():
    return TYPING_PATH, STATUS_PATH, REPLIED_PATH

def _record_replied(replied_path, for_id, kind):
    """Record completion in replied.jsonl under the shared lock (1.8.0
    reaction/no-reply completion; same file send.py final replies use)."""
    parent = os.path.dirname(os.path.abspath(replied_path))
    os.makedirs(parent, exist_ok=True)
    with open(replied_path + ".lock", "a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with open(replied_path, "a") as f:
            f.write(json.dumps({"for": str(for_id), "ts": int(time.time()),
                                "kind": kind}) + "\n")
            f.flush(); os.fsync(f.fileno())


def _record_worker_failure(for_id):
    """1.9.11: record a definite worker failure for the claimed batch
    whose newest key is --for, so the listener claimer requeues it
    within one 2s cycle instead of waiting out the 600s timeout /
    900s lease. The marker (claimed-*.jsonl.failed.json, atomic) is
    validated by the claimer against the exact batch ids; this
    command refuses when no such claimed batch exists, and is a
    no-op when the final reply already landed. Reason is fixed to
    worker_failed: no free-text reason ever reaches disk."""
    import glob as _glob
    if not for_id:
        return {"ok": False,
                "error": "worker-failed needs --for <reply_for>"}
    if _for_replied(for_id):
        return {"ok": True, "stale": True, "for": str(for_id)}
    state_dir = _state_dir()
    queue_path = os.environ.get("QUEUE_PATH") or ""
    if not queue_path:
        for cand in (os.path.join(state_dir, "queue.jsonl"),
                     os.path.join(state_dir, "telegram-queue.jsonl")):
            if os.path.exists(cand) or _glob.glob(
                    os.path.join(os.path.dirname(cand),
                                 "claimed-*.jsonl")):
                queue_path = cand
                break
        else:
            queue_path = os.path.join(state_dir, "queue.jsonl")
    qdir = os.path.dirname(os.path.abspath(queue_path))
    os.makedirs(qdir, exist_ok=True)
    with open(queue_path + ".lock", "a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for path in sorted(_glob.glob(os.path.join(qdir,
                                                   "claimed-*.jsonl"))):
            ids = []
            try:
                for line in open(path):
                    if not line.strip():
                        continue
                    try:
                        rec = json.loads(line)
                    except Exception:
                        continue
                    if not isinstance(rec, dict):
                        continue
                    key = rec.get("reply_for")
                    if key is None or str(key) == "":
                        key = rec.get("message_id")
                    if key is not None:
                        ids.append(str(key))
            except Exception:
                continue
            if not ids or ids[-1] != str(for_id):
                continue
            marker = path + ".failed.json"
            tmp = f"{marker}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
            with open(tmp, "w") as f:
                json.dump({"ids": ids, "reason": "worker_failed",
                           "ts": int(time.time()),
                           "claimed_file": os.path.basename(path)},
                          f, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, marker)
            if _timing is not None:
                try:
                    _timing.record("worker_failed", ids, state_dir=qdir)
                except Exception:
                    pass
            return {"ok": True, "for": str(for_id),
                    "reason": "worker_failed", "ids": ids}
    return {"ok": False,
            "error": "no claimed batch with that --for; nothing marked"}


TIMING_MARK_STAGES = ("context_ready", "tools_done", "answer_ready")


def _record_timing_stage(for_id, stage, allow_first=False):
    """Record one worker timing checkpoint for the claimed batch whose
    newest key is --for (first_action 1.9.12; context_ready /
    tools_done / answer_ready 1.9.20). The gap from claim to
    first_action is the unknown wake-acceptance/execute-start window,
    never model time; the checkpoints split first_action->reserve
    into context, tool work and composing the answer. No-op if
    already replied; refuses an unknown --for so timing rows cannot
    be forged for other batches, and refuses any stage outside the
    hard allowlist. Fail-open: a timing failure is reported in the
    JSON result and must never delay or retry the reply."""
    import glob as _glob
    if stage not in TIMING_MARK_STAGES and not (
            allow_first and stage == "first_action"):
        return {"ok": False,
                "error": "timing-mark --stage must be one of "
                         + "/".join(TIMING_MARK_STAGES)}
    if not for_id:
        return {"ok": False,
                "error": "timing needs --for <reply_for>"}
    if _for_replied(for_id):
        return {"ok": True, "stale": True, "for": str(for_id)}
    state_dir = _state_dir()
    for path in sorted(_glob.glob(os.path.join(state_dir,
                                               "claimed-*.jsonl"))):
        ids = []
        retry = 0
        try:
            for line in open(path):
                if not line.strip():
                    continue
                try:
                    rec = json.loads(line)
                except Exception:
                    continue
                if not isinstance(rec, dict):
                    continue
                key = rec.get("reply_for")
                if key is None or str(key) == "":
                    key = rec.get("message_id")
                if key is not None:
                    ids.append(str(key))
                stamp = rec.get("_recovery")
                if isinstance(stamp, dict):
                    retry = max(retry, int(stamp.get("retries") or 0))
        except Exception:
            continue
        if ids and ids[-1] == str(for_id):
            recorded = False
            if _timing is not None:
                try:
                    recorded = bool(_timing.record(
                        stage, ids, retry=retry, state_dir=state_dir))
                except Exception:
                    recorded = False
            return {"ok": True, "for": str(for_id), "ids": ids,
                    "retry": retry, "stage": stage,
                    "recorded": recorded}
    return {"ok": False,
            "error": "no claimed batch with that --for; nothing recorded"}


def _record_timing_tool(for_id, tool, call, phase, outcome):
    """Record one per-tool timing row for the claimed batch (1.9.22).

    Same owner/claimed gate as timing-mark: unknown --for is refused,
    already-replied is a no-op. Only tool name, call id, phase,
    outcome and times are stored — never arguments or results.
    Fail-open: a timing failure never delays the reply.
    """
    import glob as _glob
    if phase not in ("start", "end"):
        return {"ok": False,
                "error": "timing-tool --phase must be start or end"}
    if not for_id:
        return {"ok": False, "error": "timing needs --for <reply_for>"}
    if _for_replied(for_id):
        return {"ok": True, "stale": True, "for": str(for_id)}
    state_dir = _state_dir()
    for path in sorted(_glob.glob(os.path.join(state_dir,
                                               "claimed-*.jsonl"))):
        ids = []
        retry = 0
        try:
            for line in open(path):
                if not line.strip():
                    continue
                try:
                    rec = json.loads(line)
                except Exception:
                    continue
                if not isinstance(rec, dict):
                    continue
                key = rec.get("reply_for")
                if key is None or str(key) == "":
                    key = rec.get("message_id")
                if key is not None:
                    ids.append(str(key))
                stamp = rec.get("_recovery")
                if isinstance(stamp, dict):
                    retry = max(retry, int(stamp.get("retries") or 0))
        except Exception:
            continue
        if ids and ids[-1] == str(for_id):
            recorded = False
            duration = None
            if _timing is not None:
                try:
                    res = _timing.record_tool(
                        phase, tool, call, ids, retry=retry,
                        outcome=outcome, state_dir=state_dir)
                    recorded = bool(res.get("recorded"))
                    duration = res.get("duration")
                except Exception:
                    recorded = False
            return {"ok": True, "for": str(for_id), "ids": ids,
                    "retry": retry, "tool": tool, "call": call,
                    "phase": phase, "recorded": recorded,
                    "duration": duration}
    return {"ok": False,
            "error": "no claimed batch with that --for; nothing recorded"}


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--mana-synth":
        sys.stdout.buffer.write(_mana_wav(sys.stdin.read()))
        return 0
    if len(sys.argv) < 3:
        _emit({"ok": False, "error": "usage: <kind> <chat_id> [--for <id>] [--force-text] ..."})
        return 2
    kind, chat_id = sys.argv[1], sys.argv[2]
    if kind in ("photo", "video", "audio", "animation", "document"):
        kind = "file"
    args = list(sys.argv[3:])
    for_id = None
    force_text = False
    buttons_raw = None
    voice_style = None
    remove_buttons = False
    stage_raw = None
    tool_raw = None
    call_raw = None
    phase_raw = None
    outcome_raw = None
    rest = []
    i = 0
    while i < len(args):
        if args[i] == "--for" and i + 1 < len(args):
            for_id = args[i + 1]; i += 2
        elif args[i] == "--force-text":
            force_text = True; i += 1
        elif args[i] == "--buttons" and i + 1 < len(args):
            buttons_raw = args[i + 1]; i += 2
        elif args[i] == "--voice-style" and i + 1 < len(args):
            voice_style = args[i + 1].strip() or None; i += 2
        elif args[i] == "--remove-buttons":
            remove_buttons = True; i += 1
        elif args[i] == "--stage" and i + 1 < len(args):
            stage_raw = args[i + 1]; i += 2
        elif args[i] == "--tool" and i + 1 < len(args):
            tool_raw = args[i + 1]; i += 2
        elif args[i] == "--call" and i + 1 < len(args):
            call_raw = args[i + 1]; i += 2
        elif args[i] == "--phase" and i + 1 < len(args):
            phase_raw = args[i + 1]; i += 2
        elif args[i] == "--outcome" and i + 1 < len(args):
            outcome_raw = args[i + 1]; i += 2
        else:
            rest.append(args[i]); i += 1
    args = rest
    typing_path, status_path, replied_path = _paths()
    # Allowlist first, explicit exact match (1.3.1): a truthy
    # allow_chat_id / missing ALLOWED_USER_ID never opens the gate.
    if not _allowed_chat(chat_id):
        _emit({"ok": False, "error": "refusing: chat_id is not the allowlisted owner"})
        return 2
    if kind == "timing-first-action":
        out = _record_timing_stage(for_id, "first_action",
                                   allow_first=True)
        _emit(out)
        return 0 if out.get("ok") else 1
    if kind == "timing-mark":
        out = _record_timing_stage(for_id, stage_raw or "")
        _emit(out)
        return 0 if out.get("ok") else 1
    if kind == "timing-tool":
        out = _record_timing_tool(for_id, tool_raw or "",
                                  call_raw or "", phase_raw or "",
                                  outcome_raw or "unknown")
        _emit(out)
        return 0 if out.get("ok") else 1
    if kind == "worker-failed":
        out = _record_worker_failure(for_id)
        _emit(out)
        return 0 if out.get("ok") else 1
    if kind == "typing-stop":
        try:
            os.unlink(typing_path)
        except OSError:
            pass
        _emit({"ok": True})
        return 0
    if kind == "typing":
        if _for_replied(for_id):
            _sweep_orphans(chat_id, for_id)
            _emit({"ok": True, "stale": True, "for": for_id})
            return 0
        try:
            seconds = int(args[0]) if args else 900
        except ValueError:
            _emit({"ok": False, "error": "typing seconds must be an integer"})
            return 2
        seconds = max(1, min(900, seconds))
        parent = os.path.dirname(os.path.abspath(typing_path))
        os.makedirs(parent, exist_ok=True)
        tmp = f"{typing_path}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        with open(tmp, "w") as f:
            json.dump({"chat_id": int(chat_id),
                       "message_id": int(for_id) if str(for_id).isdigit() else for_id,
                       "expires": int(time.time()) + seconds}, f)
        os.replace(tmp, typing_path)
        ensure_refresher()
        try:
            _tg("sendChatAction", {"chat_id": chat_id, "action": "typing"})
        except Exception:
            pass
        _emit({"ok": True, "typing_seconds": seconds})
        return 0
    if kind == "delete":
        if not args or not str(args[0]).isdigit():
            _emit({"ok": False, "error": "delete needs a numeric message_id"})
            return 2
        out = _delete_message_tracked(chat_id, args[0],
                                      for_id=for_id, force=True)
        _emit({"ok": bool(out.get("ok")),
               "error_code": out.get("error_code"),
               "delete_pending": bool(out.get("delete_pending"))})
        return 0 if out.get("ok") else 1
    if kind == "resolve-final":
        resolution = args[0] if args else None
        out = _resolve_final(replied_path, for_id, resolution)
        if out.get("ok") and resolution in ("confirmed-sent",
                                            "abandon"):
            _sweep_orphans(chat_id, for_id)
        _emit(out)
        return 0 if out.get("ok") else 1
    if kind == "status":
        text = " ".join(args).strip()
        if not text:
            _emit({"ok": False, "error": "status text is empty"})
            return 2
        if _utf16_len(text) > MAX_TEXT_LEN:
            _emit({"ok": False, "error": "status text over 4096 chars"})
            return 2
        status_for = for_id
        if status_for is None:
            try:
                status_for = json.load(open(status_path)).get("for_message_id")
            except Exception:
                status_for = None
        if _for_replied(status_for):
            _sweep_orphans(chat_id, status_for)
            _emit({"ok": True, "stale": True, "for": status_for})
            return 0
        if status_for is not None:
            ok = _edit_live_status(chat_id, status_for, text)
            # _edit_live_status returns False for stale/newer too;
            # distinguish via replied/newer check for the caller.
            _emit({"ok": bool(ok), "stale": not ok, "for": status_for})
            return 0
        try:
            out = _tg("sendMessage", {"chat_id": chat_id, "text": text})
        except Exception as e:
            _emit({"ok": False, "error": _safe_error(e)})
            return 1
        if out.get("ok"):
            parent = os.path.dirname(os.path.abspath(status_path))
            os.makedirs(parent, exist_ok=True)
            tmp = f"{status_path}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
            with open(tmp, "w") as f:
                json.dump({"chat_id": int(chat_id),
                           "status_message_id": (out.get("result") or {}).get("message_id"),
                           "for_message_id": None}, f)
            os.replace(tmp, status_path)
        _emit({"ok": bool(out.get("ok")), "recreated": True})
        return 0 if out.get("ok") else 1
    if kind in ("react", "unreact", "no-reply"):
        # Reactions (1.8.0): react/unreact set/remove the bot reaction on
        # a message; with --for rx-<update_id> it also completes that
        # reaction event exactly once. no-reply completes a reaction-only
        # event with nothing sent (model chose neither react nor reply),
        # so the batch never requeues/re-wakes. Neither sweeps
        # typing/status of other work.
        if for_id is not None and not str(for_id).startswith("rx-"):
            _emit({"ok": False, "error": f"{kind} --for must be rx-<update_id>"})
            return 2
        if kind == "no-reply":
            if for_id is None:
                _emit({"ok": False, "error": "no-reply needs --for rx-<update_id>"})
                return 2
            _done, _through = _replied_done(replied_path)
            if _is_done(for_id, _done, _through):
                _emit({"ok": True, "stale": True, "for": for_id}); return 0
            _record_replied(replied_path, for_id, "no-reply")
            _emit({"ok": True, "no_reply": True, "for": for_id}); return 0
        if not args or not str(args[0]).isdigit():
            _emit({"ok": False, "error": f"{kind} needs a numeric message_id"})
            return 2
        emoji = args[1] if len(args) > 1 else ""
        if kind == "react" and (not emoji or len(emoji) > 16):
            _emit({"ok": False, "error": "react needs one emoji"})
            return 2
        if for_id is not None:
            _done, _through = _replied_done(replied_path)
            if _is_done(for_id, _done, _through):
                _emit({"ok": True, "stale": True, "for": for_id}); return 0
        reaction = ([{"type": "emoji", "emoji": emoji}]
                    if kind == "react" else [])
        try:
            out = _tg("setMessageReaction",
                      {"chat_id": chat_id, "message_id": args[0],
                       "reaction": json.dumps(reaction, ensure_ascii=False)})
        except Exception as e:
            _emit({"ok": False, "error": _safe_error(e)}); return 1
        if not out.get("ok"):
            _emit({"ok": False,
                   "error": _safe_error(out.get("description") or "react failed")})
            return 1
        if for_id is not None:
            _record_replied(replied_path, for_id, kind)
        _emit({"ok": True, "message_id": int(args[0]),
               "reaction": emoji if kind == "react" else None,
               "for": for_id})
        return 0
    if kind in ("edit", "edit-caption", "remove-buttons"):
        # Edit a bot message / remove its inline buttons (1.7.0). Not a
        # final reply: never consumes --for, never sweeps typing/status.
        if not args or not str(args[0]).isdigit():
            _emit({"ok": False, "error": f"{kind} needs a numeric message_id"})
            return 2
        markup, berr = _validate_buttons(buttons_raw)
        if berr:
            _emit({"ok": False, "error": berr})
            return 2
        if remove_buttons or kind == "remove-buttons":
            markup = json.dumps({"inline_keyboard": []})
        try:
            if kind == "remove-buttons":
                out = _tg("editMessageReplyMarkup",
                          {"chat_id": chat_id, "message_id": args[0],
                           "reply_markup": markup})
            else:
                text = " ".join(args[1:]).strip()
                limit = MAX_TEXT_LEN if kind == "edit" else MAX_CAPTION_LEN
                if not text or len(text) > limit:
                    _emit({"ok": False, "error": f"{kind} text must be 1..{limit} chars"})
                    return 2
                params = {"chat_id": chat_id, "message_id": args[0]}
                params["text" if kind == "edit" else "caption"] = text
                if markup is not None:
                    params["reply_markup"] = markup
                out = _tg("editMessageText" if kind == "edit"
                          else "editMessageCaption", params)
        except Exception as e:
            _emit({"ok": False, "error": _safe_error(e)})
            return 1
        _emit({"ok": bool(out.get("ok")), "message_id": int(args[0]),
               **({} if out.get("ok") else
                  {"error": _safe_error(out.get("description") or "edit failed")})})
        return 0 if out.get("ok") else 1
    # --- final reply: validate EVERYTHING before reserving --for ---
    if kind not in ("text", "file", "voice"):
        _emit({"ok": False, "error": f"unknown kind {kind!r}; nothing sent, --for not consumed"})
        return 2
    if for_id is None:
        _emit({"ok": False, "error": "missing --for <incoming message_id> (max id for a batch; file-only final MUST be numeric <id>, <id>-file is companion partial only; unique token for proactive); nothing sent"})
        return 2
    buttons_markup, _berr = _validate_buttons(buttons_raw)
    if _berr:
        _emit({"ok": False, "error": _berr + "; nothing sent, --for not consumed"})
        return 2
    text = " ".join(args).strip() if kind in ("text", "voice") else ""
    file_payload = None; file_name = None; file_method = None
    file_field = None; file_ctype = None; caption = ""
    long_voice_intro = False
    if kind == "file":
        if not args:
            _emit({"ok": False, "error": "file path missing; nothing sent, --for not consumed"})
            return 2
        caption = " ".join(args[1:]).strip()
        _ext0 = os.path.splitext(_safe_filename(args[0]))[1].lower()
        _is_voice_file = MEDIA_METHODS.get(_ext0, (None, None))[0] == "sendVoice"
        if _is_voice_file:
            caption = ""  # voice never carries text under it (1.5.2)
        elif not caption:
            _emit({"ok": False, "error": "file requires a caption (one answer bubble); nothing sent, --for not consumed"})
            return 2
        if _utf16_len(caption) > MAX_CAPTION_LEN:
            _emit({"ok": False, "error": f"caption {len(caption)} chars over {MAX_CAPTION_LEN}; nothing sent, --for not consumed"})
            return 2
        _real, _oerr = _outbox_file(args[0])
        if _oerr:
            _emit({"ok": False, "error": _oerr + "; nothing sent, --for not consumed"})
            return 2
        args[0] = _real
        try:
            size = os.path.getsize(args[0])
            if size == 0 or size > MAX_SEND:
                _emit({"ok": False, "error": f"file size {size} outside 1..{MAX_SEND}; nothing sent, --for not consumed"})
                return 2
            with open(args[0], "rb") as fh:
                file_payload = fh.read()
        except OSError as e:
            _emit({"ok": False, "error": "file unreadable: " + _safe_error(e) + "; nothing sent, --for not consumed"})
            return 2
        if not file_payload:
            _emit({"ok": False, "error": "file is empty; nothing sent, --for not consumed"})
            return 2
        file_name = _safe_filename(args[0])
        ext = os.path.splitext(file_name)[1].lower()
        file_method, file_field = MEDIA_METHODS.get(
            ext, ("sendDocument", "document"))
        if file_method == "sendPhoto":
            # Telegram sendPhoto cap is 10MB and it rejects non-image
            # bytes; downgrade to document pre-reserve instead of
            # burning a failed attempt (1.9.24).
            _magic_ok = (file_payload[:3] == b"\xff\xd8\xff"
                         or file_payload[:8] == b"\x89PNG\r\n\x1a\n"
                         or file_payload[:4] == b"RIFF")
            if size > 10 * 1024 * 1024 or not _magic_ok:
                file_method, file_field = "sendDocument", "document"
        file_ctype = ("audio/ogg" if ext in (".ogg", ".oga", ".opus")
                      else mimetypes.guess_type(file_name)[0]
                      or "application/octet-stream")
    else:
        if not text:
            _emit({"ok": False, "error": "text is empty; nothing sent, --for not consumed"})
            return 2
        if _utf16_len(text) > MAX_TEXT_LEN:
            # 1.9.19 (P2-1): checked before the voice/intro branch, so
            # a >4096 answer to a voice message is refused up front
            # instead of sending the spoken intro and then having
            # Telegram reject the text with --for already consumed.
            _emit({"ok": False, "error": f"text {len(text)} chars over {MAX_TEXT_LEN}; shorten/split is not possible in one bubble, resend shorter with same --for; nothing sent, --for not consumed"})
            return 2
        if kind == "voice" and not _voice_reply_enabled():
            kind = "text"  # text-only install (B-6): voice command = text
        if kind == "text" and not force_text and _reply_wants_voice(for_id):
            kind = "voice"
        if force_text:
            kind = "text"
        if kind == "voice":  # --force-text never synthesises (1.9.24)
            verr = _voice_length_error(text)
            if verr and verr[0] in ("voice_too_long", "voice_unspeakable"):
                # 1.9.6: long answer to a voice message: short spoken
                # intro first, then the full text (owner request).
                long_voice_intro = True
                kind = "text"
            elif verr and kind == "voice":
                _emit({"ok": False, "error": verr[0], "detail": verr[1],
                       "for": for_id, "attempt_recorded": False})
                return 2
    # Duplicate / attempt gate (after validation). 1.9.19 (P1-2/P2-7):
    # the replied lock is held only for the gate checks, the durable
    # "sending" reservation and the final record — never across
    # synthesis, sleeps or the Telegram network call, where it used
    # to block every other send/recovery for the whole upload. The
    # gate is checked before synthesis (fast duplicate refusal) and
    # again after it, atomically with the reservation, so a racing
    # duplicate worker still cannot produce a second final reply:
    # whoever reserves "sending" first wins, the other sees the
    # locked attempt and returns duplicate. A process dying during
    # synthesis has reserved nothing, so recovery can still requeue.
    style_extra = voice_style or _requested_voice_style(for_id) or None
    _prior_attempts = _read_attempts(replied_path, for_id)
    _prior_intro = _prior_intro_id(_prior_attempts)
    if _prior_intro is not None and kind == "text":
        # Intro already delivered on an earlier attempt: retry sends
        # only the text, never a second intro bubble.
        long_voice_intro = True
    if kind == "voice" and _prior_voice_fallback(_prior_attempts):
        kind = "text"  # voice already definitively failed (400)
    parent = os.path.dirname(os.path.abspath(replied_path))
    os.makedirs(parent, exist_ok=True)
    lock_f = open(replied_path + ".lock", "a+")

    def _replied_lock():
        fcntl.flock(lock_f, fcntl.LOCK_EX)

    def _replied_unlock():
        fcntl.flock(lock_f, fcntl.LOCK_UN)

    def _final_gate():
        """Caller holds the replied lock. None = proceed; otherwise
        (emit_obj, exit_code, sweep). An unresolved lock NEVER
        returns ok:true: fresh sending / ambiguous_held /
        held_access / rate_limited before next_retry / terminal all
        refuse with ok:false and zero dispatch. Expired reserved is
        retryable; expired dispatching becomes ambiguous_held."""
        now = _now()
        done, through = _replied_done(replied_path)
        if _is_done(for_id, done, through):
            return ({"ok": True, "duplicate": True, "for": for_id}, 0, True)
        attempts = _read_attempts(replied_path, for_id)
        latest = attempts[-1] if attempts else None
        effective = _effective_attempt_state(latest, now)
        if effective == "sent":
            return ({"ok": True, "duplicate": True, "for": for_id}, 0, True)
        if effective == "failed-terminal":
            return ({"ok": False, "locked_final": True,
                     "state": "failed-terminal", "for": for_id}, 1, True)
        if effective == "ambiguous_held":
            if latest.get("state") != "ambiguous_held":
                _record_attempt(
                    replied_path, for_id, "ambiguous_held",
                    attempt_id=latest.get("attempt_id"),
                    phase=latest.get("phase") or "dispatching",
                    error_code=latest.get("error_code"),
                    intro_message_id=_prior_intro_id(attempts),
                    error_kind="expired_dispatching", now=now)
            return ({"ok": False, "ambiguous": True,
                     "locked_final": True,
                     "resolution_required": True,
                     "state": "ambiguous_held", "for": for_id}, 1, True)
        if effective == "sending":
            return ({"ok": False, "locked_final": True,
                     "state": "sending", "for": for_id,
                     "deadline": latest.get("deadline")}, 1, False)
        if effective in ("held_access", "rate_limited",
                         "failed_retryable"):
            next_retry = latest.get("next_retry")
            try:
                next_retry = float(next_retry) \
                    if next_retry is not None else None
            except Exception:
                next_retry = None
            if next_retry is not None and now < next_retry:
                return ({"ok": False, "locked_final": False,
                         "retryable": True, "state": effective,
                         "for": for_id,
                         "error_code": latest.get("error_code"),
                         "retry_after": next_retry - now,
                         "next_retry": next_retry}, 1, False)
            return None
        if _failed_count(attempts) >= FAILED_CAP:
            _record_attempt(replied_path, for_id, "failed-terminal",
                            phase="resolution",
                            intro_message_id=_prior_intro_id(attempts),
                            now=now)
            return ({"ok": False, "locked_final": True,
                     "state": "failed-terminal", "for": for_id}, 1, True)
        return None

    _replied_lock()
    _blocked = _final_gate()
    _replied_unlock()
    if _blocked is not None:
        if _blocked[2]:
            _sweep_orphans(chat_id, for_id)
        _emit(_blocked[0])
        return _blocked[1]
    voice_bytes = None
    intro_bytes = None
    intro_message_id = _prior_intro
    synth_error = None
    if kind == "voice":
        notice_state = {}
        try:
            voice_bytes = synthesize_voice_with_retry(
                text,
                synth=lambda _t, notice_state=None: synthesize_voice(
                    _t,
                    on_fallback_notice=lambda msg: _edit_live_status(
                        chat_id, for_id, msg),
                    notice_state=notice_state, style_extra=style_extra),
                on_first_failure=lambda: _edit_live_status(
                    chat_id, for_id, VOICE_RETRY_STATUS),
                notice_state=notice_state)
            if not voice_bytes:
                raise RuntimeError("empty voice audio")
        except Exception as _synth_e:
            synth_error = type(_synth_e).__name__
            kind = "text"  # second failure only; same --for, once
            voice_bytes = None
        _wait_fallback_notice(notice_state)
    if long_voice_intro and intro_message_id is None:
        notice_state = {}
        try:
            intro_bytes = synthesize_voice_with_retry(
                LONG_VOICE_INTRO,
                synth=lambda _t, notice_state=None: synthesize_voice(
                    _t,
                    on_fallback_notice=lambda msg: _edit_live_status(
                        chat_id, for_id, msg),
                    notice_state=notice_state, style_extra=style_extra),
                on_first_failure=lambda: _edit_live_status(
                    chat_id, for_id, VOICE_RETRY_STATUS),
                notice_state=notice_state)
            if not intro_bytes:
                raise RuntimeError("empty intro voice audio")
        except Exception as _intro_e:
            synth_error = type(_intro_e).__name__
            intro_bytes = None  # text still goes, exactly once
        _wait_fallback_notice(notice_state)
    # Reserve only now: request fully built/validated/synthesized
    # above. The reservation carries attempt_id/owner/deadline and
    # phase=reserved; dispatch flips it to phase=dispatching under
    # the same lock, revalidating ownership, so an expired-reserved
    # owner that lost the race can never dispatch a duplicate.
    attempt_id = uuid.uuid4().hex
    _replied_lock()
    _blocked = _final_gate()
    if _blocked is None:
        _record_attempt(
            replied_path, for_id, "sending", attempt_id=attempt_id,
            phase="reserved",
            deadline=_now() + ATTEMPT_DEADLINE_SECONDS,
            intro_message_id=intro_message_id)
    _replied_unlock()
    if _blocked is not None:
        if _blocked[2]:
            _sweep_orphans(chat_id, for_id)
        _emit(_blocked[0])
        return _blocked[1]
    _timing_record("reserve", for_id)

    def _begin_dispatch(detail):
        _replied_lock()
        try:
            rows = _read_attempts(replied_path, for_id)
            latest = rows[-1] if rows else {}
            if (latest.get("attempt_id") != attempt_id
                    or latest.get("state") != "sending"):
                return False
            _record_attempt(
                replied_path, for_id, "sending",
                attempt_id=attempt_id, phase="dispatching",
                deadline=_now() + ATTEMPT_DEADLINE_SECONDS,
                intro_message_id=intro_message_id, detail=detail)
            return True
        finally:
            _replied_unlock()

    def _mark_reserved(detail):
        _replied_lock()
        try:
            rows = _read_attempts(replied_path, for_id)
            latest = rows[-1] if rows else {}
            if (latest.get("attempt_id") != attempt_id
                    or latest.get("state") != "sending"):
                return False
            _record_attempt(
                replied_path, for_id, "sending",
                attempt_id=attempt_id, phase="reserved",
                deadline=_now() + ATTEMPT_DEADLINE_SECONDS,
                intro_message_id=intro_message_id, detail=detail)
            return True
        finally:
            _replied_unlock()

    try:
        tinfo = json.load(open(typing_path))
        tmid = tinfo.get("message_id")
        fbase = str(for_id).removesuffix("-file")
        if tmid is None or str(tmid) == fbase or (
                str(tmid).isdigit() and fbase.isdigit()
                and int(tmid) <= int(fbase)):
            os.unlink(typing_path)
    except Exception:
        pass
    # Delete the status bubble BEFORE the final send (1.8.2): deleting
    # any message after the keyboard-bearing final makes clients drop
    # the 2x2 reply keyboard until the next message.
    _sweep_orphans(chat_id, for_id)
    voice_fallback = False
    out = None
    superseded = False
    try:
        if kind == "text":
            if intro_bytes and intro_message_id is None:
                if not _begin_dispatch("intro"):
                    superseded = True
                else:
                    _intro_out = _tg_file(
                        "sendVoice",
                        {"chat_id": chat_id,
                         "reply_markup": buttons_markup or KEYBOARD_MARKUP},
                        "voice", "voice.ogg", "audio/ogg", intro_bytes)
                    if _intro_out.get("ok"):
                        intro_message_id = (
                            _intro_out.get("result") or {}).get(
                                "message_id")
                        superseded = not _mark_reserved("intro_sent")
                    elif _intro_out.get("error_code") in (400, 404):
                        _mark_reserved("intro_failed_definite")
                    else:
                        out = _intro_out
            if out is None and not superseded:
                if not _begin_dispatch("final"):
                    superseded = True
                else:
                    out = _tg("sendMessage",
                              {"chat_id": chat_id, "text": text,
                               "reply_markup":
                                   buttons_markup or KEYBOARD_MARKUP})
        elif kind == "file":
            if not _begin_dispatch("final"):
                superseded = True
            else:
                _fields = {"chat_id": chat_id,
                           "reply_markup":
                               buttons_markup or KEYBOARD_MARKUP}
                if file_method != "sendVoice":
                    _fields["caption"] = caption
                out = _tg_file(file_method, _fields,
                               file_field, file_name, file_ctype,
                               file_payload)
        else:
            if not _begin_dispatch("final"):
                superseded = True
            else:
                out = _tg_file("sendVoice",
                               {"chat_id": chat_id,
                                "reply_markup":
                                    buttons_markup or KEYBOARD_MARKUP},
                               "voice", "voice.ogg", "audio/ogg",
                               voice_bytes)
                if (not out.get("ok")
                        and out.get("error_code") == 400):
                    # Exactly one controlled text fallback, and only
                    # on a definite 400: 401/403/429/5xx/ambiguous
                    # never spawn an immediate second bubble.
                    _mark_reserved("voice_failed_400")
                    if not _begin_dispatch("voice_fallback_text"):
                        superseded = True
                        out = None
                    else:
                        voice_fallback = True
                        out = _tg("sendMessage",
                                  {"chat_id": chat_id, "text": text,
                                   "reply_markup":
                                       buttons_markup or KEYBOARD_MARKUP})
    except Exception as e:
        out = _exception_dict(e)
    if superseded or out is None:
        _emit({"ok": False, "locked_final": True, "state": "sending",
               "for": for_id, "superseded": True})
        return 1
    if out.get("ok"):
        _replied_lock()
        with open(replied_path, "a") as f:
            f.write(json.dumps(
                {"for": for_id, "ts": int(time.time()),
                 "sent_message_id": (out.get("result") or {}).get("message_id"),
                 "kind_sent": ("text" if voice_fallback else kind),
                 "force_text": bool(force_text),
                 "synth_error": synth_error,
                 "text_len": len(text or ""),
                 "long_voice_intro": bool(long_voice_intro),
                 "intro_message_id": intro_message_id,
                 "voice_style": style_extra}
            ) + "\n")
            f.flush(); os.fsync(f.fileno())
        _record_attempt(replied_path, for_id, "sent",
                        attempt_id=attempt_id, phase="response",
                        intro_message_id=intro_message_id,
                        voice_fallback=voice_fallback)
        _replied_unlock()
        _timing_record("telegram_sent", for_id)
        _sweep_orphans(chat_id, for_id)
        _emit({"ok": True,
               "message_id": (out.get("result") or {}).get("message_id"),
               "intro_message_id": intro_message_id,
               **({"voice_fallback_text": True} if voice_fallback else {})})
        return 0
    verdict = _classify_final_outcome(
        out, _read_attempts(replied_path, for_id))
    _replied_lock()
    _record_attempt(replied_path, for_id, verdict["state"],
                    attempt_id=attempt_id, phase=verdict["phase"],
                    error_code=verdict["error_code"],
                    retry_after=verdict["retry_after"],
                    next_retry=verdict["next_retry"],
                    intro_message_id=intro_message_id,
                    error_kind=verdict["error_kind"],
                    voice_fallback=voice_fallback)
    _replied_unlock()
    if verdict["state"] in ("ambiguous_held", "failed-terminal"):
        _sweep_orphans(chat_id, for_id)
    _emit({"ok": False, "for": for_id, "state": verdict["state"],
           "error_code": verdict["error_code"],
           "retry_after": verdict["retry_after"],
           "next_retry": verdict["next_retry"],
           "intro_message_id": intro_message_id,
           "locked_final": verdict["state"] in (
               "ambiguous_held", "failed-terminal"),
           "ambiguous": verdict["state"] == "ambiguous_held",
           "resolution_required":
               verdict["state"] == "ambiguous_held",
           "retryable": verdict["state"] in (
               "held_access", "rate_limited", "failed",
               "failed_retryable"),
           "error": _safe_error(out.get("description")
                                or "send failed")})
    return 1

if __name__ == "__main__":
    sys.exit(main())
