"""Очередь заданий для FileSorter на компьютере пользователя.

FileSorter работает на Windows-машине, а бот — здесь, на сервере, и забирает все
сообщения себе: второй слушатель у одного бота не работает. Поэтому бот только
кладёт задание файлом в STATE_DIR/sorter/inbox, а мост на компьютере (bridge.py
в FileSorter) забирает их по SSH раз в 15 секунд и отвечает тем же ботом.

Файл пишется во временный и переименовывается: мост никогда не прочтёт
недописанное задание.
"""
import json
import os
import secrets
from datetime import datetime
from pathlib import Path

INBOX = Path(os.environ.get("STATE_DIR", "state")) / "sorter" / "inbox"


def put(kind: str, **data) -> str:
    """Положить задание; вернуть его номер — по нему кнопки находят план."""
    INBOX.mkdir(parents=True, exist_ok=True)
    job_id = data.pop("id", None) or datetime.now().strftime("%m%d%H%M%S") + secrets.token_hex(2)
    body = json.dumps({"kind": kind, "id": job_id, **data}, ensure_ascii=False)
    tmp = INBOX / f".{job_id}.{kind}.tmp"
    tmp.write_text(body, encoding="utf-8")
    tmp.rename(INBOX / f"{job_id}.{kind}.json")
    return job_id


def waiting() -> int:
    """Сколько заданий ещё не забрал компьютер."""
    return len(list(INBOX.glob("*.json"))) if INBOX.exists() else 0
