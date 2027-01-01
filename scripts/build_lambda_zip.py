#!/usr/bin/env python3
"""
Детерминированная сборка `lambda_function.zip` для всех 4 Lambda-функций проекта:
  - local-cloud-bot-webhook-router (lambda_function.webhook_router_handler)
  - local-cloud-bot                (lambda_function.lambda_handler)
  - local-cloud-bot-ecs-dispatcher (lambda_function.ecs_dispatcher_handler)
  - local-cloud-bot-telethon       (telethon_worker.telethon_handler)

Упаковывает `lambda_function.py`, `telethon_worker.py` и все модули `agent/bot_lib/*.py` -> `bot_lib/*.py`.
"""
import hashlib
import os
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT_ZIP = ROOT / "lambda_function.zip"
FIXED_ZIP_TIME = (2026, 1, 1, 0, 0, 0)


def build_zip():
    files_to_pack = [
        (ROOT / "lambda_function.py", "lambda_function.py"),
        (ROOT / "telethon_worker.py", "telethon_worker.py"),
    ]
    bot_lib_dir = ROOT / "agent" / "bot_lib"
    for py_file in sorted(bot_lib_dir.glob("*.py")):
        files_to_pack.append((py_file, f"bot_lib/{py_file.name}"))

    with zipfile.ZipFile(OUT_ZIP, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
        for src, arcname in files_to_pack:
            data = src.read_bytes()
            zi = zipfile.ZipInfo(arcname, date_time=FIXED_ZIP_TIME)
            zi.compress_type = zipfile.ZIP_DEFLATED
            zi.external_attr = 0o644 << 16
            zf.writestr(zi, data)

    digest = hashlib.sha256(OUT_ZIP.read_bytes()).hexdigest()
    size_kb = OUT_ZIP.stat().st_size / 1024
    print(f"Built {OUT_ZIP} ({size_kb:.1f} KB, {len(files_to_pack)} files, sha256={digest[:16]}...)")


if __name__ == "__main__":
    build_zip()
