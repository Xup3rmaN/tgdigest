"""Рацион питания из vault → ответ бота.

Источник — заметка `life/Рацион питания.md`, таблица в разделе «Меню на неделю»:
| День | Завтрак | Обед | Ужин | Десерт |. Меню правится в Obsidian, Syncthing
приносит заметку на сервер, бот читает её при каждой команде.
"""

import os
import re
from datetime import datetime, timedelta
from pathlib import Path

NOTE = os.environ.get("FOOD_NOTE", "life/Рацион питания.md")
DAYS = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"]
DAY_NAMES = ["понедельник", "вторник", "среду", "четверг", "пятницу", "субботу", "воскресенье"]
DAY_WORDS = {"пн": 0, "пон": 0, "вт": 1, "вто": 1, "ср": 2, "сре": 2, "чт": 3, "чет": 3,
             "пт": 4, "пят": 4, "сб": 5, "суб": 5, "вс": 6, "вос": 6}
ICONS = ["🌅", "🍲", "🌙", "🍯"]


def plain(cell: str) -> str:
    """Ячейка без markdown: **жирный**, [[ссылки]], лишние пробелы."""
    cell = re.sub(r"\*\*(.+?)\*\*", r"\1", cell)
    cell = re.sub(r"\[\[(?:[^|\]]*\|)?([^\]]+)\]\]", r"\1", cell)
    return re.sub(r"\s+", " ", cell).strip()


def load_menu(vault: Path) -> tuple[list[str], dict[str, list[str]]]:
    """(заголовки приёмов пищи, {день: [блюда]}) из таблицы «Меню на неделю»."""
    text = (vault / NOTE).read_text(encoding="utf-8")
    section = text.split("## Меню на неделю", 1)
    if len(section) < 2:
        raise ValueError("в заметке нет раздела «Меню на неделю»")
    rows = [l for l in section[1].split("\n## ", 1)[0].splitlines() if l.strip().startswith("|")]
    table = [[plain(c) for c in r.strip().strip("|").split("|")] for r in rows]
    table = [r for r in table if not all(set(c) <= set("-: ") for c in r)]  # без |---|
    head, body = table[0], table[1:]
    return head[1:], {r[0]: r[1:] for r in body if r and r[0] in DAYS}


def which_day(arg: str, now: datetime) -> int | None:
    """Номер дня недели по аргументу команды; None — нужна вся неделя."""
    arg = arg.strip().lower()
    if arg in ("неделя", "неделю", "week", "w", "все", "всё"):
        return None
    if arg in ("", "сегодня", "today"):
        return now.weekday()
    if arg in ("завтра", "tomorrow"):
        return (now.weekday() + 1) % 7
    return DAY_WORDS.get(arg[:3], DAY_WORDS.get(arg[:2], now.weekday()))


def food_report(vault: Path, arg: str, now: datetime) -> str:
    try:
        meals, menu = load_menu(vault)
    except FileNotFoundError:
        return f"Не нашёл заметку {NOTE} в vault."
    except Exception as e:
        return f"Не смог прочитать меню: {e}"

    day = which_day(arg, now)
    if day is not None:
        date = now + timedelta(days=(day - now.weekday()) % 7)
        dishes = menu.get(DAYS[day])
        if not dishes:
            return f"На {DAY_NAMES[day]} в меню ничего нет."
        lines = [f"🍽 **Рацион на {DAY_NAMES[day]}, {date:%d.%m}**", ""]
        for icon, meal, dish in zip(ICONS, meals, dishes):
            if dish and dish not in ("—", "-"):
                lines.append(f"{icon} **{meal}:** {dish}")
        if day == now.weekday():
            lines += ["", "⏱ " + today_line(vault, now)]
        return "\n".join(lines)

    lines = ["🍽 **Рацион на неделю**"]
    for i, d in enumerate(DAYS):
        dishes = menu.get(d)
        if not dishes:
            continue
        mark = " ← сегодня" if i == now.weekday() else ""
        lines.append(f"\n**{d}**{mark}")
        for icon, meal, dish in zip(ICONS, meals, dishes):
            if dish and dish not in ("—", "-"):
                lines.append(f"{icon} {dish}")
    return "\n".join(lines)


# ---------- время приёмов пищи (2026-11-15) ----------
# Черта «Еда только в приёмы пищи» без записи времени не проверяется: любой
# перекус задним числом можно назвать приёмом. Бот пишет время каждого приёма
# в журнал, и через неделю по нему ставятся окна, а не наугад.

import asyncio as _asyncio

LOG_NOTE = os.environ.get("MEALS_NOTE", "life/Журнал еды.md")
MEALS = ["Завтрак", "Обед", "Ужин", "Перекус"]   # перекус — вне трёх приёмов, нарушение черты
DAY_END_HOUR = 5   # как у целей: еда в 01:30 — это ещё вчерашний день
LOG_ROW = re.compile(r"^\| (\d{4}-\d{2}-\d{2}) \| (\d{2}:\d{2}) \| (\S+) \|", re.M)
LOG_HEADER = """---
tags: [life, food]
aliases: [журнал еды, время еды]
---

> [!abstract] Журнал еды
> Ведёт бот TgDigest: `/eat` — кнопки «Завтрак / Обед / Ужин / Перекус», или `/eat обед`.
> Записывается **время** каждого приёма. Цель — увидеть настоящий режим и по нему поставить окна приёмов
> в [[Рацион питания]]. Перекус и четвёртый приём за день — нарушение [[Еда только в приёмы пищи]].
> День кончается в 5:00 (MSK), как у целей.

| Дата | Время | Приём | Через |
|---|---|---|---|
"""
_lock = _asyncio.Lock()


def meal_day(now: datetime) -> str:
    return (now - timedelta(hours=DAY_END_HOUR)).strftime("%Y-%m-%d")


def which_meal(arg: str) -> str | None:
    a = arg.strip().lower()
    for key, meal in (("зав", "Завтрак"), ("об", "Обед"), ("уж", "Ужин"), ("пер", "Перекус"), ("сна", "Перекус")):
        if a.startswith(key):
            return meal
    return None


def eaten(vault: Path, day: str) -> list[tuple[str, str]]:
    """[(время, приём)] за день по журналу."""
    try:
        text = (vault / LOG_NOTE).read_text(encoding="utf-8")
    except OSError:
        return []
    return [(t, m) for d, t, m in LOG_ROW.findall(text) if d == day]


def _gap(a: str, b: str) -> str:
    h1, m1 = map(int, a.split(":")); h2, m2 = map(int, b.split(":"))
    mins = (h2 * 60 + m2) - (h1 * 60 + m1)
    if mins < 0:
        mins += 24 * 60
    return f"{mins // 60} ч {mins % 60:02d} мин"


async def log_meal(vault: Path, meal: str, now: datetime) -> tuple[str, bool]:
    """Записать приём. Возвращает (ответ, нарушение ли это черты)."""
    day, at = meal_day(now), now.strftime("%H:%M")
    path = vault / LOG_NOTE
    async with _lock:
        before = eaten(vault, day)
        gap = _gap(before[-1][0], at) if before else "—"
        text = path.read_text(encoding="utf-8") if path.exists() else LOG_HEADER
        text = text.rstrip("\n") + f"\n| {day} | {at} | {meal} | {gap} |\n"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(path)
    meals = [m for _, m in before if m != "Перекус"]
    broken = meal == "Перекус" or (len(meals) >= 3)
    lines = [f"Записал: {meal.lower()} в {at}" + (f", через {gap} после прошлого." if before else ".")]
    if meal != "Перекус" and meal in meals:
        lines.append(f"⚠️ {meal} сегодня уже был — проверь, тот ли приём нажал.")
    if broken:
        lines.append("⚠️ Это вне трёх приёмов — нарушение «Еда только в приёмы пищи».")
    lines.append("")
    lines.append(today_line(vault, now))
    return "\n".join(lines), broken


def today_line(vault: Path, now: datetime) -> str:
    rows = eaten(vault, meal_day(now))
    if not rows:
        return "Сегодня приёмов ещё не записано. /eat — записать."
    return "Сегодня: " + ", ".join(f"{m.lower()} {t}" for t, m in rows)
