#!/usr/bin/env python3
"""Generate or verify MANIFEST.sha256 for a bridge release.

Usage:
    python3 scripts/release-manifest.py            # (re)generate the manifest
    python3 scripts/release-manifest.py --verify   # verify; exit nonzero on mismatch

The manifest lists the SHA-256 of every release file (worker, listener,
hook, send script, the rest of the scripts, docs, VERSION, CHANGELOG,
RELEASE and the PDF manual) in standard `sha256sum` format, so
`sha256sum -c MANIFEST.sha256` works too. The manifest itself is not
listed: a file cannot contain its own hash. See RELEASE.md.
"""
import hashlib
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MANIFEST = os.path.join(ROOT, "MANIFEST.sha256")

FILES = [
    "VERSION",
    "LICENSE",
    ".gitignore",
    "CHANGELOG.md",
    "RELEASE.md",
    "README.md",
    "TECHNICAL-REFERENCE.md",
    "worker.js",
    "scripts/listener.py",
    "scripts/hook-check.sh",
    "scripts/send-telegram.py",
    "scripts/deploy.py",
    "scripts/typing_refresher.py",
    "scripts/transcribe-tinyasr.py",
    "scripts/transcribe-cf.py",
    "scripts/transcribe-voice.py",
    "scripts/release-manifest.py",
    "scripts/test_worker_timeout_recovery.py",
    "scripts/bridge_timing.py",
    "scripts/test_stage_timing.py",
    "scripts/bridge_locks.py",
    "scripts/test_deadlock_locks.py",
    "scripts/test_config_autoload.py",
    "scripts/test_awake_reaction_callback_held.py",
    "scripts/test_review_fixes.py",
    "scripts/test_final_send_recovery.py",
    "scripts/test_audit_fixes.py",
    "scripts/test_hook_gate_heartbeat.py",
    "scripts/test_hoda_sama_fixes.py",
    "scripts/test_queued_unclaimed_heartbeat.py",
    "scripts/build-manual-pdf.py",
    "scripts/stt-worker/worker.js",
    "scripts/stt-worker/deploy.py",
    "scripts/bridge.env.example",
    "wrangler.toml.example",
    "telegram-bridge-setup-manual.pdf",
]


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def generate():
    lines = []
    missing = []
    for rel in FILES:
        path = os.path.join(ROOT, rel)
        if not os.path.isfile(path):
            missing.append(rel)
            continue
        lines.append(f"{sha256_of(path)}  {rel}")
    if missing:
        print("MISSING release files, manifest not written:")
        for rel in missing:
            print(f"  {rel}")
        return 1
    with open(MANIFEST, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lines) + "\n")
    version = ""
    try:
        version = open(os.path.join(ROOT, "VERSION"), encoding="utf-8").read().strip()
    except OSError:
        pass
    print(f"MANIFEST.sha256 written: {len(lines)} entries, version {version or 'unknown'}")
    return 0


def verify():
    if not os.path.isfile(MANIFEST):
        print("MANIFEST.sha256 not found; run without --verify to generate it")
        return 1
    expected = {}
    for line in open(MANIFEST, encoding="utf-8"):
        line = line.rstrip("\n")
        if not line.strip():
            continue
        digest, sep, rel = line.partition("  ")
        if not sep or len(digest) != 64:
            print(f"BAD manifest line: {line!r}")
            return 1
        expected[rel] = digest
    problems = []
    for rel in FILES:
        if rel not in expected:
            problems.append(f"NOT LISTED {rel}")
    for rel, digest in expected.items():
        path = os.path.join(ROOT, rel)
        if not os.path.isfile(path):
            problems.append(f"MISSING {rel}")
        elif sha256_of(path) != digest:
            problems.append(f"MISMATCH {rel}")
    if problems:
        print(f"MANIFEST verify FAILED: {len(problems)} problem(s) over {len(expected)} entries")
        for p in problems:
            print(f"  {p}")
        return 1
    print(f"MANIFEST verify OK: {len(expected)} entries, 0 mismatches")
    return 0


if __name__ == "__main__":
    args = sys.argv[1:]
    if args in (["--verify"], ["--check"]):
        sys.exit(verify())
    elif not args:
        sys.exit(generate())
    else:
        print(__doc__)
        sys.exit(2)
