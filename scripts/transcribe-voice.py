#!/usr/bin/env python3
"""Local speech-to-text for Telegram bridge voice messages.

Audio never leaves this machine: faster-whisper runs locally with a model
kept under ~/workspace/models/. Usage:

    .venv-stt/bin/python transcribe_voice.py <audio-file> [--language fa]

Prints the transcript to stdout. Model dir can be overridden with
WHISPER_MODEL_DIR; default ~/workspace/models/whisper-small.
"""
import argparse
import os
import sys
import time


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("audio")
    ap.add_argument("--language", default="fa")
    ap.add_argument("--model-dir", default=os.environ.get(
        "WHISPER_MODEL_DIR",
        os.path.expanduser("~/workspace/models/whisper-small")))
    args = ap.parse_args()

    import subprocess
    import tempfile

    from faster_whisper import WhisperModel

    t0 = time.time()
    # Decode with ffmpeg first: Telegram voice is OGG/Opus and the bundled
    # PyAV build cannot open it reliably.
    with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tmp:
        wav = tmp.name
    try:
        subprocess.run(
            ["ffmpeg", "-y", "-v", "error", "-i", args.audio,
             "-ar", "16000", "-ac", "1", wav],
            check=True)
        import wave

        import numpy as np

        with wave.open(wav) as wf:
            frames = wf.readframes(wf.getnframes())
        audio = np.frombuffer(frames, dtype=np.int16).astype(np.float32) / 32768.0
        model = WhisperModel(args.model_dir, device="cpu",
                             compute_type="int8", cpu_threads=4)
        segments, info = model.transcribe(
            audio, language=args.language, beam_size=5, vad_filter=True)
        text = "".join(seg.text for seg in segments).strip()
    finally:
        os.unlink(wav)
    print(text)
    print(f"[stt] lang={info.language} p={info.language_probability:.2f} "
          f"dur={info.duration:.1f}s elapsed={time.time()-t0:.1f}s",
          file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
