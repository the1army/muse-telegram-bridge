#!/usr/bin/env python3
"""Dry test for 1.9.13 status/outbox lock discipline (status/outbox deadlock fix)."""
import fcntl
import os
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bridge_locks as L

PASS = FAIL = 0

def check(name, cond):
    global PASS, FAIL
    if cond:
        PASS += 1
    else:
        FAIL += 1
        print("FAIL", name)

with tempfile.TemporaryDirectory() as d:
    status = os.path.join(d, "status.json")
    open(status, "w").write('{"chat_id":1,"status_message_id":9,"for_message_id":5}')

    check("grace constant 120", L.ORPHAN_GRACE_SECONDS == 120)
    check("send takes outbox", isinstance(
        L.lock_for_method("sendMessage", status, d), type(L.outbox_lock(d))))
    # lock paths distinct
    check("distinct lock files",
          L.status_lock_path(status) != L.outbox_lock_path(d))

    # outbox held only around send: free before and after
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

    check("outbox free before send", try_lock(L.outbox_lock_path(d)))
    with L.lock_for_method("sendVoice", status, d):
        check("outbox held during send", not try_lock(L.outbox_lock_path(d)))
        check("status free during send", try_lock(L.status_lock_path(status)))
    check("outbox free after send", try_lock(L.outbox_lock_path(d)))

    with L.lock_for_method("editMessageText", status, d):
        check("status held during edit", not try_lock(L.status_lock_path(status)))
        check("outbox free during edit", try_lock(L.outbox_lock_path(d)))
    with L.lock_for_method("getUpdates", status, d):
        check("poll takes neither lock",
              try_lock(L.status_lock_path(status))
              and try_lock(L.outbox_lock_path(d)))

    # fixed order status -> outbox, concurrent, no deadlock
    done = []
    def worker(n):
        for _ in range(20):
            with L.status_then_outbox(status, d):
                time.sleep(0.001)
            with L.lock_for_method("sendMessage", status, d):
                time.sleep(0.001)
            with L.lock_for_method("deleteMessage", status, d):
                time.sleep(0.001)
        done.append(n)
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    t0 = time.time()
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=20)
    check("concurrent sends no deadlock", len(done) == 6)
    check("concurrent fast", time.time() - t0 < 20)

    # orphan grace: not before 120, yes at/after, owner retained always
    old = time.time() - 200
    os.utime(status, (old, old))
    check("owner active retained past grace",
          not L.orphan_due(status, owner_active=True))
    check("orphan due after grace", L.orphan_due(status, owner_active=False))
    recent = time.time() - 119
    os.utime(status, (recent, recent))
    check("orphan not due at 119s", not L.orphan_due(status, owner_active=False))
    exact = time.time() - 120
    os.utime(status, (exact, exact))
    check("orphan due at 120s",
          L.orphan_due(status, owner_active=False, now=exact + 120))
    check("missing status not orphan",
          not L.orphan_due(os.path.join(d, "nope.json"), owner_active=False))

print(f"deadlock locks: {PASS} pass / {FAIL} fail")
sys.exit(1 if FAIL else 0)
