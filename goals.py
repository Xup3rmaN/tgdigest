"""Цели дня: список на сегодня с галочками, невыполненное переносится на завтра.

Хранятся в vault — `plans/Цели дня.md`, таблица «Дата | Цель | Сделано | Переносов».
Syncthing разносит файл на остальные устройства, в Obsidian его видно как обычную заметку.

  /goals                  — цели на сегодня, кнопками: нажал — ✅, нажал ещё раз — снял
  /goals 1) ролик 2) пост — добавить цели на сегодня (номера, переносы строк или «;»)
  в полночь (MSK)         — невыполненные цели вчерашних дней получают «❌ перенос»,
                            а на сегодня появляются копии с переносов +1
"""

import asyncio
import os
import re
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

NOTE = os.environ.get("GOALS_NOTE", "plans/Цели дня.md")
TZ = ZoneInfo(os.environ.get("TZ_NAME", "UTC"))
ROW = re.compile(r"^\| (\d{4}-\d{2}-\d{2}) \| (.*?) \|(.*?)\| (\d+) \|$", re.M)   # «Сделано» может быть пустой: «| |»
HEADER = """---
tags: [plan, goals]
aliases: [цели дня, задачи дня]
---

> [!abstract] Цели дня
> Ведёт бот: `/goals 1) … 2) …` — поставить, кнопки в `/goals` — отметить.
> День кончается, когда ложусь спать: не отмечено до 5:00 (MSK) — «❌ перенос», цель встаёт на следующий день; «Переносов» растёт.

| Дата | Цель | Сделано | Переносов |
|---|---|---|---|
"""

lock = asyncio.Lock()


# День целей кончается не в полночь, а когда пользователь лёг спать (решение 09.11).
# Бот этого не видит, поэтому «день» длится до DAY_END_HOUR утра: отметки в 01:30 идут во вчерашний.
DAY_END_HOUR = 5


def today() -> str:
    return (datetime.now(TZ) - timedelta(hours=DAY_END_HOUR)).strftime("%Y-%m-%d")


def parse(text: str) -> list[str]:
    """«1) ролик 2) пост», строки или «;» → список целей."""
    text = text.strip()
    parts = re.split(r"(?:^|\s)\d+[).]\s+", text)
    if len([p for p in parts if p.strip()]) <= 1:
        parts = re.split(r"[\n;]+", text)
    return [re.sub(r"\s+", " ", p).strip(" -•").replace("|", "/") for p in parts if p.strip(" -•")]


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8") if path.exists() else HEADER


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _rows(text: str):
    return [m.groups() for m in ROW.finditer(text)]   # (дата, цель, сделано, переносов)


def _rollover(text: str, day: str) -> tuple[str, list[tuple[str, int]]]:
    """Невыполненное прошлых дней → «❌ перенос» + копия на `day`. Возвращает текст и перенесённое."""
    moved = []

    def mark(m):
        d, goal, done, n = m.groups()
        if d < day and not done.strip():
            moved.append((goal, int(n) + 1))
            return f"| {d} | {goal} | ❌ перенос | {n} |"
        return m.group(0)

    text = ROW.sub(mark, text)
    if moved:
        text = text.rstrip("\n") + "\n" + "".join(f"| {day} | {g} | | {n} |\n" for g, n in moved)
    return text, moved


async def rollover(vault: Path) -> list[tuple[str, int]]:
    path = vault / NOTE
    async with lock:
        text, moved = _rollover(_read(path), today())
        if moved:
            _write(path, text)
    return moved


async def add(vault: Path, goals: list[str]) -> int:
    path = vault / NOTE
    async with lock:
        text, _ = _rollover(_read(path), today())
        have = {g for d, g, _, _ in _rows(text) if d == today()}
        new = [g for g in goals if g not in have]
        text = text.rstrip("\n") + "\n" + "".join(f"| {today()} | {g} | | 0 |\n" for g in new)
        _write(path, text)
    return len(new)


async def toggle(vault: Path, k: int) -> str | None:
    """Переключить k-ю цель сегодняшнего дня. Возвращает её текст."""
    path = vault / NOTE
    async with lock:
        text, _ = _rollover(_read(path), today())
        i, hit = -1, None

        def flip(m):
            nonlocal i, hit
            d, goal, done, n = m.groups()
            if d != today():
                return m.group(0)
            i += 1
            if i != k:
                return m.group(0)
            hit = goal
            return f"| {d} | {goal} | {'' if done.strip() else '✅'} | {n} |"

        text = ROW.sub(flip, text)
        if hit is not None:
            _write(path, text)
    return hit


def today_list(vault: Path) -> list[tuple[str, bool, int]]:
    text, _ = _rollover(_read(vault / NOTE), today())
    return [(g, bool(done.strip()), int(n)) for d, g, done, n in _rows(text) if d == today()]


def report(vault: Path) -> str:
    items = today_list(vault)
    if not items:
        return "На сегодня целей нет.\nПоставь: /goals 1) … 2) …"
    done = sum(1 for _, ok, _ in items if ok)
    lines = [f"Цели на {datetime.now(TZ):%d.%m}: {done} из {len(items)}", ""]
    for k, (g, ok, n) in enumerate(items, 1):
        carry = f"  (перенос ×{n})" if n else ""
        lines.append(f"{'✅' if ok else '⬜'} {k}. {g}{carry}")
    return "\n".join(lines)
