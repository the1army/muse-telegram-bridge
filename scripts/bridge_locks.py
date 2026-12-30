"""Status/outbox lock discipline (1.9.13, status/outbox deadlock fix ported).

Rules, root-cause for the AB-BA deadlock hit on one install:
- Two independent file locks: status lock and outbox lock.
- Fixed acquisition order whenever both are needed: status, then outbox.
  Never outbox, then status.
- The outbox lock is held ONLY around the real Telegram send call,
  never during synthesis, status edits, sleeps or queue work.
- An unanswered owner's status bubble is retained: orphan sweep never
  deletes a bubble whose owner batch is still queued/claimed.
- A true orphan (owner neither queued, claimed nor replied) is swept
  only after a 120-second grace period, never before.
No network or waiting happens under the queue lock; these locks are
separate from it and are never taken while holding it in reverse order.
"""
import contextlib
import fcntl
import json
import os
import time

ORPHAN_GRACE_SECONDS = 120

_SEND_METHODS = {
    "sendMessage", "sendPhoto", "sendVoice", "sendAudio", "sendDocument",
    "sendVideo", "sendAnimation", "sendSticker", "sendMediaGroup",
}
_STATUS_METHODS = {"editMessageText", "editMessageCaption", "deleteMessage"}


def status_lock_path(status_path):
    return status_path + ".lock"


def outbox_lock_path(state_dir):
    return os.path.join(state_dir, "outbox.lock")


@contextlib.contextmanager
def file_lock(path):
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    with open(path, "a+") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh, fcntl.LOCK_UN)


@contextlib.contextmanager
def status_lock(status_path):
    with file_lock(status_lock_path(status_path)):
        yield


@contextlib.contextmanager
def outbox_lock(state_dir):
    """Held only around the real send; callers must not sleep/synthesize
    inside this block."""
    with file_lock(outbox_lock_path(state_dir)):
        yield


@contextlib.contextmanager
def status_then_outbox(status_path, state_dir):
    """The only legal nesting order: status first, then outbox."""
    with status_lock(status_path):
        with outbox_lock(state_dir):
            yield


def lock_for_method(method, status_path, state_dir):
    """Context manager serializing one Telegram call: sends take the
    outbox lock only for the call itself; status edits/deletes take the
    status lock. Other methods take neither. A caller already holding
    the status lock that sends must use status_then_outbox ordering —
    send methods never take the status lock, so no AB-BA cycle exists."""
    if method in _SEND_METHODS:
        return outbox_lock(state_dir)
    if method in _STATUS_METHODS:
        return status_lock(status_path)
    return contextlib.nullcontext()


def orphan_due(status_path, owner_active, now=None):
    """True when the status bubble is a true orphan past grace.

    owner_active: True while the owner batch is queued or claimed
    (unanswered) — such a bubble is always retained. Otherwise the
    bubble is swept only once the status file is at least
    ORPHAN_GRACE_SECONDS old."""
    if owner_active:
        return False
    try:
        mtime = os.path.getmtime(status_path)
    except OSError:
        return False
    return (now if now is not None else time.time()) - mtime >= ORPHAN_GRACE_SECONDS


def read_status(status_path):
    try:
        with open(status_path) as fh:
            info = json.load(fh)
        return info if isinstance(info, dict) else {}
    except Exception:
        return {}
