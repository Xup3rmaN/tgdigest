"""Штрафы за нарушения черт → журнал в vault.

Источник черт — заметки `life/*.md` со свойством `type: черта`. Журнал —
`life/Журнал штрафов.md`: строка таблицы на каждое нарушение, упражнение по
кругу (CYCLE), строка «Следующий штраф: …» обновляется. Syncthing разносит
журнал на остальные устройства.

  /fine                 — кнопки черт: нажал → записано
  /fine шепот 3         — то же текстом, с количеством; вес уровня — из журнала
  /queue                — очередь невыполненных: сколько всего и по порядку
  /done                 — отметить все невыполненные штрафы выполненными

Отрабатываются штрафы не сразу, а в окна (FINE_TIMES, по умолчанию утро,
день и вечер — решение пользователя 2026-11-02): записал нарушение — и
работаешь дальше, а в окно бот присылает очередь. Десять-тринадцать подходов
посреди работы в день рвали концентрацию сильнее, чем сами нагрузки.
"""

import asyncio
import os
import re
from datetime import datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

NOTE = os.environ.get("FINES_NOTE", "life/Журнал штрафов.md")
TRAITS_DIR = os.environ.get("TRAITS_DIR", "life")
TZ = ZoneInfo(os.environ.get("TZ_NAME", "UTC"))
# Окна отработки: в эти часы бот присылает очередь штрафов.
FINE_TIMES = [time.fromisoformat(t.strip())
              for t in os.environ.get("FINE_TIMES", "10:00,14:00,20:00").split(",") if t.strip()]


def next_window(now: datetime) -> datetime:
    """Ближайшее окно отработки после now."""
    today = [datetime.combine(now.date(), t, now.tzinfo) for t in FINE_TIMES]
    upcoming = [r for r in today if r > now]
    return min(upcoming) if upcoming else today[0] + timedelta(days=1)
# Круг из шести (с 2026-10-28). Здесь — лёгкий уровень, на случай если таблиц
# в журнале нет. Тяжелее уровень — тот же шаг тяжелее, но не выше посильного в
# одном подходе: вредный — больше повторений, жёсткий и кринж — подходы
# («2×20»). Таблицы «Уровни тяжести» и «Шаг круга» в самом журнале, бот читает
# их оттуда (см. levels).
CYCLE = ["15 отжиманий", "30 скручиваний", "20 приседаний", "5 подтягиваний", "20 гиперэкстензий", "планка 1 мин"]
STEPS = ["Отжимания", "Скручивания", "Приседания", "Подтягивания", "Гиперэкстензии", "Планка"]
WORDS = ["отжиманий", "скручиваний", "приседаний", "подтягиваний", "гиперэкстензий", "планка"]

# Короткие слова, которыми удобно писать с телефона → кусок имени черты.
ALIASES = {
    "шеп": "бормочу", "шёп": "бормочу", "бормот": "бормочу",
    "зуб": "зубами", "скреж": "зубами", "скрип": "зубами",
    "лиц": "лицо", "мат": "мата",
    "тг": "чаты", "телег": "чаты", "дискорд": "чаты", "вк": "чаты", "чат": "чаты", "почт": "чаты",
    "эмоц": "эмоций", "смех": "эмоций", "засмея": "эмоций",
    "стук": "пристукиваю", "пристук": "пристукиваю",
    "чавк": "чавкаю", "шмыг": "носом", "нос": "носом", "еда": "разговариваю во время еды", "разговор": "разговариваю во время еды",
    "сует": "суетливых", "паразит": "паразитов", "осанк": "осанка", "сутул": "осанка",
    "ночь": "на ночь", "телефон": "суетливых",
    "перекус": "приёмы пищи", "приём": "приёмы пищи", "прием": "приёмы пищи", "ел ": "приёмы пищи",
    "ну": "паразитов", "в принципе": "паразитов", "в целом": "паразитов",
    "отвлёк": "одна задача", "отвлек": "одна задача", "задач": "одна задача", "переключ": "одна задача",
    "стоя": "стоя",
    "кринж": "кринж", "крин": "кринж",
}

lock = asyncio.Lock()


def traits(vault: Path) -> list[str]:
    out = []
    for p in sorted((vault / TRAITS_DIR).glob("*.md")):
        try:
            head = p.read_text(encoding="utf-8")[:400]
        except OSError:
            continue
        if re.search(r"^type:\s*черта\s*$", head, re.M):
            out.append(p.stem)
    return out


def find_trait(text: str, names: list[str]) -> str | None:
    low = text.lower()
    for key, part in ALIASES.items():
        if low.startswith(key):
            hits = [n for n in names if part in n.lower()]
            if hits:
                return hits[0]
    hits = [n for n in names if low[:5] and low[:5] in n.lower()]
    return hits[0] if len(hits) == 1 else None


def levels(text: str) -> tuple[dict[str, str], dict[str, list[str]]]:
    """Из журнала: черта → уровень, и уровень → шесть шагов круга с повторениями.

    Таблицы «Уровни тяжести» (| Уровень | вес | [[черты]] |) и «Шаг круга»
    (| Отжимания | 15 | 25 | 2×20 | … |). Чего нет — лёгкий уровень, круг CYCLE.
    """
    trait_level: dict[str, str] = {}
    for m in re.finditer(r"^>?\s*\|\s*([^|\[\]]+?)\s*\|[^|\[\]]*\|(.*\[\[.*)\|\s*$", text, re.M):
        for name in re.findall(r"\[\[([^\]|#]+)", m.group(2)):
            trait_level[name.strip()] = m.group(1).strip()

    head = re.search(r"^>?\s*\|\s*Шаг круга\s*\|(.*)\|\s*$", text, re.M)
    cols = [re.sub(r"\s*×.*", "", c).strip() for c in head.group(1).split("|")] if head else []

    table: dict[str, list[str]] = {}
    for k, row in enumerate(STEPS):
        m = re.search(rf"^>?\s*\|\s*{row}\s*\|(.*)\|\s*$", text, re.M)
        if not m:
            continue
        for level, cell in zip(cols, (c.strip() for c in m.group(1).split("|"))):
            num = re.match(r"(?:\d+×)?\d+(?:,\d+)?", cell)
            if not num:
                continue
            steps = table.setdefault(level, list(CYCLE))
            steps[k] = f"планка {num.group(0)} мин" if k == 5 else f"{num.group(0)} {WORDS[k]}"
    return trait_level, table


def _next_index(text: str) -> int:
    # По виду упражнения, а не по точной строке: числа в круге меняются
    # (8 подтягиваний стали 5), а место в круге остаётся.
    m = re.search(r"\*\*Следующий штраф:\s*(.+?)\.\*\*", text)
    if m:
        for k, word in enumerate(WORDS):
            if word in m.group(1):
                return k
    return 0


def _write(path: Path, text: str) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


async def add(vault: Path, trait: str, what: str, count: int = 1) -> str:
    path = vault / NOTE
    async with lock:
        text = path.read_text(encoding="utf-8")
        i = _next_index(text)
        day = datetime.now(TZ).strftime("%Y-%m-%d")
        trait_level, table = levels(text)
        level = trait_level.get(trait, "Лёгкий")
        steps = table.get(level, CYCLE)
        given, rows = [], ""
        for _ in range(max(1, min(count, 20))):
            ex = steps[i % len(CYCLE)]
            given.append(ex)
            rows += f"| {day} | [[{trait}]] | {what} | {ex} | |\n"
            i += 1
        anchor = "\n## Итоги по дням"
        if anchor in text:
            before, after = text.split(anchor, 1)
            text = before.rstrip("\n") + "\n" + rows + anchor + after
        else:
            text = text.rstrip("\n") + "\n" + rows
        text = re.sub(r"\*\*Следующий штраф:.*?\*\*", f"**Следующий штраф: {CYCLE[i % len(CYCLE)]}.**", text, count=1)
        _write(path, text)
        today = len(re.findall(rf"^\| {day} \|", text, re.M))
        waiting = len(pending(text))
    return (f"Записал: {trait} ×{len(given)} — уровень «{level}»\nВ очередь: " + ", ".join(given) +
            f"\nСледующий: {CYCLE[i % len(CYCLE)]}. Сегодня нарушений: {today}."
            f"\nВ очереди всего: {waiting}. Отработка — в окно {next_window(datetime.now(TZ)):%H:%M},"
            " сейчас работай дальше.")


# Невыполненная строка журнала: последняя ячейка «Сделан» пустая или «1/2» —
# часть подходов уже сделана (штраф «2×20» отрабатывается по подходу).
PENDING = re.compile(r"^\| (\d{4}-\d{2}-\d{2}) \| \[\[(.+?)\]\] \| (.*?) \| (.+?) \|\s*(?:(\d+)/(\d+))?\s*\|$", re.M)


def pending(text: str) -> list[tuple[str, str, str, str]]:
    """Невыполненные штрафы по порядку журнала: (дата, черта, что случилось, упражнение)."""
    return [m.groups()[:4] for m in PENDING.finditer(text)]


def _sets(ex: str) -> tuple[int, str]:
    """«2×20 гиперэкстензий» → (2, «20 гиперэкстензий»); «планка 2×1 мин» → (2, «планка 1 мин»)."""
    m = re.search(r"(\d+)×", ex)
    return (int(m.group(1)), ex.replace(m.group(0), "", 1)) if m else (1, ex)


def units(text: str) -> list[dict]:
    """Очередь по подходам: каждый подход — отдельный пункт, отрабатываются в любом порядке.

    line — номер строки журнала (по нему кнопка отмечает), part/sets — «1/2».
    """
    out = []
    for m in PENDING.finditer(text):
        day, trait, what, ex, done_n, _ = m.groups()
        sets, one = _sets(ex)
        line = text.count("\n", 0, m.start())
        for part in range(int(done_n or 0) + 1, sets + 1):
            out.append({"line": line, "day": day, "trait": trait.split("|")[-1].rstrip("\\"),
                        "what": what, "ex": one, "part": part, "sets": sets})
    return out


def unit_label(u: dict) -> str:
    return u["ex"] + (f" {u['part']}/{u['sets']}" if u["sets"] > 1 else "")


def totals(items) -> str:
    """Сумма по упражнениям: «45 отжиманий · 60 скручиваний · планка 3 мин»."""
    # «2×20 отжиманий» — сорок в сумме: подходы складываются.
    sums: dict[str, float] = {}
    for *_, ex in items:
        m = (re.match(r"(?P<key>планка) (?:(?P<sets>\d+)×)?(?P<n>\d+(?:,\d+)?) мин", ex)
             or re.match(r"(?:(?P<sets>\d+)×)?(?P<n>\d+)\s+(?P<key>.+)", ex))
        if not m:
            continue
        key = m.group("key")
        amount = float(m.group("n").replace(",", ".")) * int(m.group("sets") or 1)
        sums[key] = sums.get(key, 0) + amount
    keys = sorted(sums, key=lambda k: WORDS.index(k) if k in WORDS else 99)

    def show(n: float) -> str:
        return (f"{n:g}").replace(".", ",")

    return " · ".join(f"планка {show(sums[k])} мин" if k == "планка" else f"{show(sums[k])} {k}" for k in keys)


def queue(vault: Path, show: int = 15) -> tuple[str, int]:
    """Текст очереди и сколько в ней подходов."""
    try:
        items = units((vault / NOTE).read_text(encoding="utf-8"))
    except OSError:
        return "Журнал штрафов не найден.", 0
    if not items:
        return "Очередь пуста — долгов нет.", 0
    lines = [f"В очереди подходов: {len(items)}", f"Всего: {totals([(u['ex'],) for u in items])}", ""]
    for i, u in enumerate(items[:show], 1):
        lines.append(f"{i}. {u['day'][8:10]}.{u['day'][5:7]} · {u['trait']} — {unit_label(u)}")
    if len(items) > show:
        lines.append(f"… и ещё {len(items) - show}")
    lines.append("\nВ любом порядке: сделал подход — нажми его кнопку.")
    return "\n".join(lines), len(items)


async def done_unit(vault: Path, line: int) -> bool:
    """Отметить один подход штрафа в строке line: «1/2» → «2/2» = «✅ (дд.мм)»."""
    path = vault / NOTE
    async with lock:
        text = path.read_text(encoding="utf-8")
        rows = text.split("\n")
        if line >= len(rows):
            return False
        m = PENDING.match(rows[line])
        if not m:
            return False
        sets, _ = _sets(m.group(4))
        n = int(m.group(5) or 0) + 1
        mark = f"✅ ({datetime.now(TZ):%d.%m})" if n >= sets else f"{n}/{sets}"
        head = rows[line].rstrip()[:-1].rstrip()          # без последней «|»
        head = head[:head.rfind("|") + 1]                  # без старой отметки
        rows[line] = f"{head} {mark} |"
        _write(path, "\n".join(rows))
    return True


async def done_first(vault: Path, n: int = 1) -> str:
    """Отметить выполненными n самых старых штрафов из очереди."""
    path = vault / NOTE
    async with lock:
        text = path.read_text(encoding="utf-8")
        left = n

        def mark(m):
            nonlocal left
            if left <= 0:
                return m.group(0)
            left -= 1
            return m.group(0).rstrip()[:-1].rstrip() + " ✅ |"

        new = PENDING.sub(mark, text)
        marked = n - left
        if marked:
            _write(path, new)
    return f"Отмечено: {marked}." if marked else "Невыполненных штрафов нет."


async def done(vault: Path) -> str:
    path = vault / NOTE
    async with lock:
        text = path.read_text(encoding="utf-8")
        new, n = re.subn(r"^(\| \d{4}-\d{2}-\d{2} \|[^\n]*\|)\s*(?:\d+/\d+)?\s*\|$", r"\1 ✅ |", text, flags=re.M)
        if n:
            _write(path, new)
    return f"Отмечено выполненными: {n}." if n else "Невыполненных штрафов нет."
