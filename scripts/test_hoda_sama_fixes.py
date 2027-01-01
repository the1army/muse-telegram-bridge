#!/usr/bin/env python3
"""Regression tests for Hoda/Sama audit fixes (1.9.27)."""
import os, ssl, sys
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
fails = []
def check(name, cond):
    print(("PASS " if cond else "FAIL ") + name)
    if not cond: fails.append(name)

send = open(os.path.join(ROOT, "scripts/send-telegram.py")).read()
listener = open(os.path.join(ROOT, "scripts/listener.py")).read()
worker = open(os.path.join(ROOT, "worker.js")).read()
hook = open(os.path.join(ROOT, "scripts/hook-check.sh")).read()
gitignore = open(os.path.join(ROOT, ".gitignore")).read()

check("locks fail-closed send", "refusing unlocked call" in send)
check("locks fail-closed listener", "refusing unlocked call" in listener)
check("retry_after clamp both", send.count("3600.0") >= 1 and listener.count("3600.0") >= 1)
check("tls ambiguous both", send.count("SSLCertVerificationError") == 1 and listener.count("SSLCertVerificationError") == 1)
check("body/http conflict ambiguous", "conflict" in send and "conflict" in listener)
check("ok without message_id ambiguous", "ok without numeric message_id" in send and "ok without numeric message_id" in listener)
check("held in dedupe", 'held-*.jsonl' in listener)
check("download part rename", ".part" in listener and "os.replace(part, dest)" in listener)
check("offset bak", 'STATE_PATH + ".bak"' in listener)
check("delete-pending quarantine", ".corrupt-" in send and ".corrupt-" in listener)
check("held_access cap", "held_access_exhausted" in send)
check("torn attempt ambiguous", "torn_attempt_log" in send)
check("utf16 length", "_utf16_len" in send)
check("worker schema after auth", "Schema bootstrap only for authenticated" in worker)
check("worker status claim CAS", "status_message_id=-1" in worker)
check("worker atomic queue claim", "COALESCE(claimed_until,0) <= ?" in worker)
check("glass cancel rollback", worker.count("DELETE FROM local_commands") >= 2)
check("payload scrub", "text=NULL, context=NULL" in worker)
check("hook secret not argv", 'curl -s -m 3 -K -' in hook and '-H "Authorization: Bearer $QS"' not in hook)
check("gitignore secrets", "config.env" in gitignore and "wrangler.toml" in gitignore)
check("version 1.9.28", open(os.path.join(ROOT, "VERSION")).read().strip() == "1.9.28")
print(f"\nhoda/sama fixes: {21 - len(fails)} pass / {len(fails)} fail")
sys.exit(1 if fails else 0)
