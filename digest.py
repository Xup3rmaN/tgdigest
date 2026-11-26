"""Дневное саммари выбранных Telegram-чатов в хранилище Obsidian.

Два клиента в одном процессе:
  * user — ваш аккаунт (Telethon), только читает чаты;
  * bot  — бот из @BotFather, через него вы выбираете чаты и запускаете саммари.

Каждый день в DIGEST_TIME сообщения за сутки уходят в DeepSeek, а готовая
заметка ложится в VAULT_DIR/OUT_SUBDIR/ГГГГ-ММ-ДД (id чатов).md. Дальше её
разносит Syncthing.
"""

import asyncio
import json
import logging
import os
import re
import tempfile
from datetime import datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from openai import AsyncOpenAI
from telethon import Button, TelegramClient, events
from telethon.errors import MessageNotModifiedError
from telethon.tl.types import User

import fines
import food
import goals
import mail
import sorter_queue

log = logging.getLogger("tgdigest")

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
DEEPSEEK_KEY = os.environ["DEEPSEEK_API_KEY"]
DEEPSEEK_MODEL = os.environ.get("DEEPSEEK_MODEL", "deepseek-chat")

VAULT_DIR = Path(os.environ.get("VAULT_DIR", "/srv/obsidian"))
OUT_SUBDIR = os.environ.get("OUT_SUBDIR", "inbox/tg-digest")
STATE_DIR = Path(os.environ.get("STATE_DIR", "state"))
TZ = ZoneInfo(os.environ.get("TZ_NAME", "UTC"))
DIGEST_TIME = time.fromisoformat(os.environ.get("DIGEST_TIME", "23:30"))

# Сколько сообщений брать из одного чата за день. Чат, где за сутки больше,
# — это поток, а не переписка, и саммари по нему всё равно будет общим.
MAX_MESSAGES = int(os.environ.get("MAX_MESSAGES", "3000"))
# Размер куска переписки для одного запроса. У deepseek-chat контекст 128K
# токенов; 60 тысяч символов — с большим запасом даже для кириллицы.
CHUNK_CHARS = 60_000

CHATS_FILE = STATE_DIR / "chats.json"
CHANNELS_FILE = STATE_DIR / "channels.json"
MODE_FILE = STATE_DIR / "mode.txt"

# Режим бота: с чем работают /chats, /add, /list, /day, /period и прочие.
# Каналы — своим списком и своей подсказкой модели: пост канала — это не
# реплика в разговоре, и «кто что решил» про него спрашивать бессмысленно.
CHATS, CHANNELS = "chats", "channels"

user = TelegramClient(str(STATE_DIR / "user"), API_ID, API_HASH)
bot = TelegramClient(str(STATE_DIR / "bot"), API_ID, API_HASH)
llm = AsyncOpenAI(api_key=DEEPSEEK_KEY, base_url="https://api.deepseek.com")

owner_id: int = 0
# Последний вывод /chats: номер в списке → (id, название). Нужен, чтобы
# /add принимал короткий номер, а не длинный id.
last_listing: dict[int, tuple[int, str]] = {}
digest_lock = asyncio.Lock()


# ---------- выбранные чаты ----------

def current_mode() -> str:
    try:
        return CHANNELS if MODE_FILE.read_text("utf-8").strip() == CHANNELS else CHATS
    except OSError:
        return CHATS


def set_mode(mode: str) -> None:
    MODE_FILE.write_text(mode, "utf-8")


def list_file(kind: str | None = None) -> Path:
    return CHANNELS_FILE if (kind or current_mode()) == CHANNELS else CHATS_FILE


def load_chats(kind: str | None = None) -> dict[int, str]:
    """Выбранные чаты — или каналы, смотря по режиму (или по `kind`)."""
    path = list_file(kind)
    if not path.exists():
        return {}
    return {int(k): v for k, v in json.loads(path.read_text("utf-8")).items()}


def save_chats(chats: dict[int, str], kind: str | None = None) -> None:
    list_file(kind).write_text(json.dumps(chats, ensure_ascii=False, indent=1), "utf-8")


def mode_word(kind: str | None = None) -> str:
    return "каналы" if (kind or current_mode()) == CHANNELS else "чаты"


# ---------- сбор сообщений ----------

def sender_name(msg) -> str:
    s = msg.sender
    if s is None:
        return "?"
    if isinstance(s, User):
        name = " ".join(p for p in (s.first_name, s.last_name) if p)
        return name or (s.username or str(s.id))
    return getattr(s, "title", None) or "?"


def media_tag(msg) -> str:
    if msg.photo:
        return "[фото]"
    if msg.video or msg.gif:
        return "[видео]"
    if msg.voice:
        return "[голосовое]"
    if msg.document:
        return "[файл]"
    if msg.poll:
        return "[опрос]"
    return ""


async def collect(chat_id: int, start, end, limit: int = MAX_MESSAGES,
                  stamp_format: str = "%H:%M", ids: bool = False) -> list[str]:
    """Строки переписки за [start, end) в хронологическом порядке.

    За период в метке нужна и дата: «03.10 14:20», иначе модель не отличит
    понедельник от пятницы. ids=True — в начале строки номер сообщения (#123),
    чтобы модель могла на него сослаться.
    """
    lines = []
    async for msg in user.iter_messages(chat_id, offset_date=end, limit=limit):
        if msg.date < start:
            break
        text = (msg.message or "").strip()
        tag = media_tag(msg)
        if not text and not tag:
            continue  # служебные: вступил, закрепил и т. п.
        await msg.get_sender()
        stamp = msg.date.astimezone(TZ).strftime(stamp_format)
        if ids:
            stamp = f"#{msg.id} {stamp}"
        reply = " ↩" if msg.reply_to else ""
        lines.append(f"{stamp} {sender_name(msg)}{reply}: {tag} {text}".replace("  ", " ").strip())
    lines.reverse()
    return lines


def chunks(lines: list[str]) -> list[str]:
    out, cur, size = [], [], 0
    for ln in lines:
        if size + len(ln) > CHUNK_CHARS and cur:
            out.append("\n".join(cur))
            cur, size = [], 0
        cur.append(ln)
        size += len(ln) + 1
    if cur:
        out.append("\n".join(cur))
    return out


# ---------- DeepSeek ----------

SYSTEM_PROMPT = """Ты делаешь саммари Telegram-чата за день или за период для личной базы знаний в Obsidian.
Пиши по-русски, сжато, в Markdown, без вступлений и без заголовка первого уровня.
Структура:
- **Главное** — 3–7 пунктов за день, до 12 за период: о чём говорили, что решили, что важного узнали.
  За период держи хронологию: когда тема появилась и чем кончилась.
- **Ссылки и материалы** — только если в переписке были полезные ссылки, книги, инструменты (сохраняй URL как есть).
- **Задачи и договорённости** — только если они были: кто, что, к какому сроку.
Пропускай флуд, приветствия, стикеры. Если ничего содержательного не было — ответь одной строкой «Ничего важного»."""

CHANNEL_PROMPT = """Ты делаешь сводку постов Telegram-канала за день или за период для личной базы знаний в Obsidian.
Пиши по-русски, сжато, в Markdown, без вступлений и без заголовка первого уровня.
Структура:
- **Главное** — 3–7 пунктов за день, до 12 за период: о чём писал канал, какие новости, мысли и выводы.
  Один пункт — одна тема; если тема шла несколько постов подряд, сведи её в один пункт.
  За период держи хронологию: что появилось, как развивалось.
- **Стоит открыть** — 1–3 поста, которые полезно прочитать целиком: о чём и почему, с датой и временем поста.
- **Ссылки и материалы** — только полезные ссылки, книги, инструменты из постов (сохраняй URL как есть).
Пропускай рекламу, розыгрыши и посты-заглушки. Если ничего содержательного не было — ответь одной строкой «Ничего важного»."""


async def ask(prompt: str, system: str = SYSTEM_PROMPT) -> str:
    resp = await llm.chat.completions.create(
        model=DEEPSEEK_MODEL,
        messages=[{"role": "system", "content": system},
                  {"role": "user", "content": prompt}],
        temperature=0.3,
    )
    return resp.choices[0].message.content.strip()


async def summarize(title: str, lines: list[str], span: str = "за день",
                    kind: str = CHATS) -> str:
    """`span` — о каком отрезке речь: «за день» или «за 1–7 октября 2026»."""
    channel = kind == CHANNELS
    system = CHANNEL_PROMPT if channel else SYSTEM_PROMPT
    what, text = ("Канал", "Посты") if channel else ("Чат", "Переписка")
    parts = chunks(lines)
    if len(parts) == 1:
        return await ask(f"{what} «{title}». {text} {span}:\n\n{parts[0]}", system)
    # Длинный отрезок: сначала каждый кусок отдельно, потом сводим.
    partial = [await ask(f"{what} «{title}», {text.lower()} {span}, часть {i} из {len(parts)}:\n\n{p}", system)
               for i, p in enumerate(parts, 1)]
    joined = "\n\n---\n\n".join(partial)
    return await ask(f"{what} «{title}». Ниже сводки частей {span} — сведи их в одну, "
                     f"убрав повторы и сохранив хронологию:\n\n{joined}", system)


# ---------- заметка ----------

MONTHS = ["января", "февраля", "марта", "апреля", "мая", "июня", "июля",
          "августа", "сентября", "октября", "ноября", "декабря"]


def human_day(day) -> str:
    return f"{day.day} {MONTHS[day.month - 1]} {day.year}"


def human_span(first, last) -> str:
    """«13 октября 2026», «1–7 октября 2026», «28 сентября – 3 октября 2026»."""
    if first == last:
        return human_day(first)
    if (first.year, first.month) == (last.year, last.month):
        return f"{first.day}–{last.day} {MONTHS[last.month - 1]} {last.year}"
    if first.year == last.year:
        return f"{first.day} {MONTHS[first.month - 1]} – {last.day} {MONTHS[last.month - 1]} {last.year}"
    return f"{human_day(first)} – {human_day(last)}"


def write_note(name: str, body: str) -> Path:
    out_dir = VAULT_DIR / OUT_SUBDIR
    out_dir.mkdir(parents=True, exist_ok=True)
    target = out_dir / name
    # Пишем во временный файл и переносим одним rename, чтобы Syncthing не успел
    # разослать полузаписанную заметку.
    #
    # Временный файл — в той же папке, а не в STATE_DIR: служба запущена с
    # ReadWritePaths, и systemd монтирует state и хранилище по отдельности.
    # Rename между ними падает с EXDEV «Invalid cross-device link».
    # Имя — по образцу временных файлов самого Syncthing: их он не рассылает.
    fd, tmp = tempfile.mkstemp(dir=out_dir, prefix=".syncthing.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(body)
        os.chmod(tmp, 0o644)
        os.replace(tmp, target)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    return target


def chat_ids_part(chats: dict[int, str]) -> str:
    """« (-1001234, 5678)» — id чатов в имени заметки, сразу после даты."""
    return " (" + ", ".join(str(c) for c in chats) + ")"


def chats_property(chats: dict[int, str], key: str = "chats") -> str:
    # json.dumps даёт строку в кавычках — валидный YAML при любых символах в названии.
    return f"{key}:" + "".join(f"\n  - {json.dumps(t, ensure_ascii=False)}"
                               for t in chats.values()) + "\n"


async def make_digest(day, kind: str | None = None) -> tuple[Path | None, str]:
    """Саммари за календарный день `day` (по TZ). Возвращает путь и отчёт для бота."""
    return await make_note(day, day, kind=kind)


# Длиннее — уже не саммари, а пересказ архива: и запросов к модели много, и
# в общей заметке всё равно останется только самое крупное.
MAX_PERIOD_DAYS = 62


def safe_name(title: str) -> str:
    """Название чата, годное для имени файла на любой системе, куда его разнесёт Syncthing."""
    cleaned = re.sub(r'[\\/:*?"<>|\n\r\t]+', " ", title).strip(" .")
    return re.sub(r"\s+", " ", cleaned)[:60] or "chat"


async def make_note(first, last, only: dict[int, str] | None = None,
                    kind: str | None = None) -> tuple[Path | None, str]:
    """Одно саммари за дни с `first` по `last` включительно (по TZ).

    День — частный случай: first == last, и заметка зовётся как раньше,
    ГГГГ-ММ-ДД.md. Период ложится в ГГГГ-ММ-ДД_ГГГГ-ММ-ДД.md.

    `only` — один чат вместо всех выбранных. Тогда в имени заметки и название
    чата: иначе саммари по одному чату затёрло бы общее за те же даты.

    `kind` — чаты или каналы; по умолчанию текущий режим. Общая заметка по
    каналам получает в имени слово «каналы», чтобы не затереть заметку чатов.
    """
    kind = kind or current_mode()
    channel = kind == CHANNELS
    async with digest_lock:
        chats = only or load_chats(kind)
        if not chats:
            return None, (f"{mode_word(kind).capitalize()} не выбраны — режим «{mode_word(kind)}», "
                          f"добавьте их через /chats и /add.")

        single = first == last
        days = (last - first).days + 1

        start = datetime.combine(first, time.min, TZ)
        end = min(datetime.combine(last + timedelta(days=1), time.min, TZ), datetime.now(TZ))

        human = human_span(first, last)
        span = "за день" if single else f"за {human}"
        stamp = "%H:%M" if single else "%d.%m %H:%M"

        sections, quiet, failed = [], [], []
        for chat_id, title in chats.items():
            try:
                lines = await collect(chat_id, start, end, limit=MAX_MESSAGES * days,
                                      stamp_format=stamp)
                if not lines:
                    quiet.append(title)
                    continue
                summary = await summarize(title, lines, span, kind)
                sections.append(f"## {title}\n\n{summary}\n\n*{len(lines)} "
                                f"{'постов' if channel else 'сообщ.'}*")
            except Exception as e:
                log.exception("чат %s (%s)", title, chat_id)
                failed.append(f"{title}: {e}")

        front = f"---\ndate: {first.isoformat()}\n"
        if not single:
            front += f"date_end: {last.isoformat()}\n"
        front += chats_property(chats, "channels" if channel else "chats")
        tags = ["tg-digest"] + ([] if single else ["tg-digest-period"]) + (["tg-channels"] if channel else [])
        front += f"tags: [{', '.join(tags)}]\n---\n"

        if only:
            heading = f"# {next(iter(only.values()))} — {human}"
        else:
            heading = f"# {'Каналы' if channel else 'Telegram'} за {human}"
        body = [front, heading + "\n"]
        body += sections or [f"Ни в одном {'канале' if channel else 'чате'} {span} "
                             f"не было {'постов' if channel else 'сообщений'}.\n"]
        if quiet:
            body.append(f"\n---\nБез {'постов' if channel else 'сообщений'}: " + ", ".join(quiet))
        if failed:
            body.append("\n---\nНе удалось обработать:\n" + "\n".join(f"- {x}" for x in failed))

        name = first.isoformat() if single else f"{first.isoformat()}_{last.isoformat()}"
        name += chat_ids_part(chats)
        if only:
            name += " " + safe_name(next(iter(only.values())))
        elif channel:
            name += " каналы"
        path = write_note(name + ".md", "\n\n".join(body) + "\n")

        if channel:
            report = f"Каналы за {human}: {len(sections)} с постами, {len(quiet)} без."
        else:
            report = f"Саммари за {human}: {len(sections)} чат(ов) с сообщениями, {len(quiet)} без."
        if failed:
            report += "\nОшибки:\n" + "\n".join(failed)
        return path, report + f"\n→ {OUT_SUBDIR}/{path.name}"


# ---------- поиск по чатам ----------

# Сколько сообщений брать на один вариант запроса и сколько показывать в ответе.
SEARCH_PER_QUERY = 40
SEARCH_SHOW = 15

QUERIES_PROMPT = """Пользователь ищет что-то в своих Telegram-чатах. Telegram ищет по словам,
поэтому придумай 6–10 коротких поисковых запросов (1–2 слова), которыми это могли назвать
в переписке: синонимы, сленг, английские варианты, частые опечатки. Сначала самые вероятные.
Ответь только JSON-массивом строк."""

PICK_PROMPT = """Ниже запрос пользователя и пронумерованные сообщения из его Telegram-чатов.
Выбери сообщения, которые действительно помогают с запросом (например, человек предлагает
услугу, есть контакт, ссылка, рекомендация), самые полезные — первыми.
Ответь только JSON-массивом объектов {"n": номер, "why": "до 10 слов, чем полезно"}.
Если подходящих нет — пустой массив []."""


def parse_json(text: str):
    # DeepSeek иногда оборачивает ответ в ```json … ```.
    m = re.search(r"\[.*\]", text, re.S)
    try:
        return json.loads(m.group(0)) if m else []
    except json.JSONDecodeError:
        return []


def msg_link(chat, msg_id: int) -> str:
    # Ссылка есть только у каналов и супергрупп; в личке и малых группах её нет.
    if isinstance(chat, User):
        return ""
    if getattr(chat, "username", None):
        return f"https://t.me/{chat.username}/{msg_id}"
    if getattr(chat, "megagroup", False) or getattr(chat, "broadcast", False):
        return f"https://t.me/c/{chat.id}/{msg_id}"
    return ""


async def search_chats(request: str) -> str:
    queries = parse_json(await ask(request, QUERIES_PROMPT))
    queries = [q.strip() for q in dict.fromkeys([request, *queries])
               if isinstance(q, str) and q.strip()]

    found = {}  # (чат, сообщение) → находка; так одно сообщение не попадёт дважды
    for q in queries:
        # entity=None — глобальный поиск по всем диалогам аккаунта.
        async for msg in user.iter_messages(None, search=q, limit=SEARCH_PER_QUERY):
            key = (msg.chat_id, msg.id)
            if key in found or not (msg.message or "").strip():
                continue
            chat = await msg.get_chat()
            await msg.get_sender()
            found[key] = {
                "chat": getattr(chat, "title", None) or sender_name(msg),
                "date": msg.date.astimezone(TZ).strftime("%d.%m.%y"),
                "from": sender_name(msg),
                "text": msg.message.strip(),
                "link": msg_link(chat, msg.id),
            }
    if not found:
        return f"Ничего не нашлось. Пробовал: {', '.join(queries)}"

    hits = list(found.values())
    listing = "\n\n".join(f"{i}. [{h['chat']}, {h['date']}, {h['from']}] {h['text'][:500]}"
                          for i, h in enumerate(hits, 1))
    picks = parse_json(await ask(f"Запрос: {request}\n\n{listing[:CHUNK_CHARS]}", PICK_PROMPT))

    rows = []
    for p in picks:
        n = p.get("n") if isinstance(p, dict) else None
        if not isinstance(n, int) or not 1 <= n <= len(hits):
            continue
        h = hits[n - 1]
        text = h["text"][:200] + ("…" if len(h["text"]) > 200 else "")
        rows.append(f"• {h['chat']} · {h['date']} · {h['from']}\n"
                    f"{p.get('why', '')}\n«{text}»" + (f"\n{h['link']}" if h["link"] else ""))
        if len(rows) >= SEARCH_SHOW:
            break
    head = f"Запросы: {', '.join(queries)}\nНайдено сообщений: {len(hits)}, подходящих: {len(rows)}"
    return head + ("\n\n" + "\n\n".join(rows) if rows else "\n\nНичего подходящего среди найденного.")


# ---------- проблемы и боли ----------

PROBLEMS_DAYS = 7

PROBLEMS_PROMPT = """Ты исследуешь Telegram-чат и ищешь проблемы и боли людей: на что жалуются,
где застряли, что не получается, что ищут и не могут найти, за что готовы платить, что раздражает.
Каждая строка переписки начинается с номера сообщения вида #123.
Пиши по-русски, в Markdown, без вступлений и без заголовков. Сгруппируй похожие жалобы
в одну проблему, самые частые и острые — первыми. Формат каждой проблемы:

**Короткое название боли** — суть в одном предложении. Упоминаний: N.
> «короткая дословная цитата» #номер

(1–3 цитаты, номер сообщения обязателен.) Флуд, рекламу и вопросы без боли пропускай.
Если проблем нет — ответь одной строкой «Проблем не найдено»."""


async def find_problems(title: str, lines: list[str]) -> str:
    parts = chunks(lines)
    if len(parts) == 1:
        return await ask(f"Чат «{title}»:\n\n{parts[0]}", PROBLEMS_PROMPT)
    partial = [await ask(f"Чат «{title}», часть {i} из {len(parts)}:\n\n{p}", PROBLEMS_PROMPT)
               for i, p in enumerate(parts, 1)]
    joined = "\n\n---\n\n".join(partial)
    return await ask(f"Чат «{title}». Ниже проблемы из разных частей переписки — сведи их "
                     f"в один список: одинаковые объедини и сложи упоминания, цитаты с "
                     f"номерами сохрани:\n\n{joined}", PROBLEMS_PROMPT)


def link_refs(text: str, chat) -> str:
    """#123 → ссылка на сообщение, если у чата есть ссылки (группы и каналы)."""
    def repl(m):
        url = msg_link(chat, int(m.group(1)))
        return f"[#{m.group(1)}]({url})" if url else m.group(0)
    return re.sub(r"#(\d+)\b", repl, text)


async def make_problems(selected: dict[int, str], days: int) -> tuple[Path, str]:
    """Боли людей в чатах `selected` за последние `days` дней. Путь к заметке и текст для бота."""
    async with digest_lock:
        end = datetime.now(TZ)
        start = end - timedelta(days=days)
        sections, quiet, failed = [], [], []
        for chat_id, title in selected.items():
            try:
                lines = await collect(chat_id, start, end, limit=MAX_MESSAGES,
                                      stamp_format="%d.%m %H:%M", ids=True)
                if not lines:
                    quiet.append(title)
                    continue
                found = link_refs(await find_problems(title, lines), await user.get_entity(chat_id))
                cut = " (лимит, начало периода не вошло)" if len(lines) >= MAX_MESSAGES else ""
                sections.append(f"## {title}\n\n{found}\n\n*{len(lines)} сообщ.{cut}*")
            except Exception as e:
                log.exception("проблемы: чат %s (%s)", title, chat_id)
                failed.append(f"{title}: {e}")

        human = human_span(start.date(), end.date())
        front = (f"---\ndate: {start.date().isoformat()}\ndate_end: {end.date().isoformat()}\n"
                 + chats_property(selected) + "tags: [tg-problems]\n---\n")
        body = [front, f"# Проблемы и боли за {human}\n"]
        body += sections or ["За период в выбранных чатах не было сообщений.\n"]
        if quiet:
            body.append("\n---\nБез сообщений: " + ", ".join(quiet))
        if failed:
            body.append("\n---\nНе удалось обработать:\n" + "\n".join(f"- {x}" for x in failed))
        name = f"Проблемы {end.date().isoformat()}{chat_ids_part(selected)}.md"
        path = write_note(name, "\n\n".join(body) + "\n")

        # В Telegram нет заголовков и цитат Markdown — заменяем на жирный и отступ.
        bot_text = "\n\n".join(body[1:])
        bot_text = re.sub(r"^#+ (.+)$", r"**\1**", bot_text, flags=re.M)
        bot_text = re.sub(r"^> ?", "  ▸ ", bot_text, flags=re.M)
        return path, bot_text + f"\n\n→ {OUT_SUBDIR}/{path.name}"


# ---------- расписание ----------

async def scheduler():
    while True:
        now = datetime.now(TZ)
        run_at = datetime.combine(now.date(), DIGEST_TIME, TZ)
        if run_at <= now:
            run_at += timedelta(days=1)
        log.info("следующее саммари: %s", run_at)
        await asyncio.sleep((run_at - now).total_seconds())

        # По расписанию — обе сводки, независимо от режима: режим лишь говорит,
        # с чем работают команды. Каналы — только если их выбрали.
        for kind in (CHATS, CHANNELS):
            if kind == CHANNELS and not load_chats(CHANNELS):
                continue
            try:
                _, report = await make_digest(run_at.date(), kind)
            except Exception as e:
                log.exception("саммари по расписанию (%s)", kind)
                report = f"Саммари ({mode_word(kind)}) не получилось: {e}"
            try:
                await bot.send_message(owner_id, report)
            except Exception:
                log.exception("не смог отправить отчёт")


async def mail_scheduler():
    """Сводка почты утром и вечером (MAIL_TIMES)."""
    while True:
        now = datetime.now(TZ)
        run_at = mail.next_run(now)
        log.info("следующая сводка почты: %s", run_at)
        await asyncio.sleep((run_at - now).total_seconds())
        try:
            report = await mail.mail_report(STATE_DIR)
        except Exception as e:
            log.exception("сводка почты")
            report = f"Сводку почты получить не удалось: {e}"
        try:
            # Лимит сообщения — 4096 символов; режем по абзацам, как reply_long.
            part = ""
            for block in report.split("\n\n"):
                if part and len(part) + len(block) + 2 > 4000:
                    await bot.send_message(owner_id, part, link_preview=False)
                    part = ""
                part = f"{part}\n\n{block}" if part else block
            await bot.send_message(owner_id, part[:4096], link_preview=False)
        except Exception:
            log.exception("не смог отправить сводку почты")


async def fines_scheduler():
    """Окна отработки штрафов (FINE_TIMES): очередь — с кнопками «Сделал»."""
    while True:
        now = datetime.now(TZ)
        run_at = fines.next_window(now)
        log.info("следующее окно штрафов: %s", run_at)
        await asyncio.sleep((run_at - now).total_seconds())
        try:
            text, rows = queue_view()
            if fines.queue(VAULT_DIR)[1]:
                await bot.send_message(owner_id, "Окно штрафов — отработай очередь.\n\n" + text, buttons=rows)
        except Exception:
            log.exception("окно штрафов")


async def goals_scheduler():
    """В DAY_END_HOUR утра (MSK) невыполненные цели переносятся на новый день — и бот говорит, какие.
    Не в полночь: день целей кончается, когда пользователь ложится спать."""
    while True:
        now = datetime.now(TZ)
        run_at = datetime.combine(now.date(), datetime.min.time(), TZ) + timedelta(hours=goals.DAY_END_HOUR, minutes=1)
        if run_at <= now:
            run_at += timedelta(days=1)
        await asyncio.sleep((run_at - now).total_seconds())
        try:
            moved = await goals.rollover(VAULT_DIR)
            if moved:
                lines = [f"⬜ {g}  (перенос ×{n})" for g, n in moved]
                await bot.send_message(owner_id, "Вчера не сделано — перенёс на сегодня:\n" + "\n".join(lines),
                                       buttons=goals_view()[1])
        except Exception:
            log.exception("перенос целей")


# ---------- команды бота ----------

HELP = """Режим сейчас: {mode}. /mode — переключить чаты ⇄ каналы.
В режиме «каналы» все команды ниже работают с отдельным списком каналов.

Команды:
/chats [поиск] — ваши чаты (или каналы) с номерами (последние 40 или по названию)
/chats ютуб youtube — несколько слов: найдёт названия с любым из них
/add 3 7 12 — добавить чаты по номерам из /chats
/remove 2 — убрать чат по номеру из /list
/list — выбранные чаты
/now — саммари за сегодня прямо сейчас
/yesterday — переделать саммари за вчера
/day 13.10 — саммари за любой день
/period 01.10 07.10 — одно общее саммари за период (до 62 дней)
/period 1 15.09 30.09 — то же, но только по чату №1 из /list (и /day 1 13.10)
Даты можно и так: 2026-10-13, 13.10.2026.
/search превьюшер для ютуба — поиск по всем вашим чатам с подбором формулировок
/problems — проблемы и боли людей по всему /list за 7 дней
/problems 2 5 30д — только №2 и №5 из /list, за 30 дней
/food — рацион на сегодня; /food завтра, /food пт, /food неделя
/eat — записать время приёма пищи кнопкой; /eat обед — сразу. Перекус и 4-й приём — кнопка штрафа
/fine — штраф: кнопки черт; /fine шепот 3 — текстом
/queue — очередь штрафов по подходам: отмечай любой в любом порядке, или все; /done — все выполнены
/goals — цели на сегодня с галочками; /goals 1) … 2) … — поставить. Не сделано до 5 утра — перенос на завтра
/mail — сводка почты сейчас: уведомления VK и Авито целиком, письма строкой, рассылки счётчиком
/sort картинки с котами в 1Pictures — FileSorter на компьютере: план словами, «Применить» кнопкой
/sortnow — уборка папок сейчас; /sortdry — что сделала бы, без переноса; /sortundo fix-… — вернуть
Саммари по расписанию — каждый день в {t}: и по чатам, и по каналам, если они выбраны.
Сводка почты — {mt}."""


def help_text() -> str:
    mt = (" и ".join(x.strftime("%H:%M") for x in mail.MAIL_TIMES)
          if mail.ENABLED else "выключена: нет MAIL_USER / MAIL_APP_PASSWORD")
    return HELP.format(t=DIGEST_TIME.strftime("%H:%M"), mode=mode_word(), mt=mt)


def owner_only(handler):
    async def wrapped(event):
        if event.sender_id != owner_id:
            return
        await handler(event)
    return wrapped


@owner_only
async def on_help(event):
    await event.reply(help_text())


@owner_only
async def on_mode(event):
    """/mode — переключить; /mode каналы или /mode чаты — выбрать явно."""
    said = (event.pattern_match.group(1) or "").strip().lower()
    if said.startswith(("канал", "channel")):
        mode = CHANNELS
    elif said.startswith(("чат", "chat")):
        mode = CHATS
    else:
        mode = CHATS if current_mode() == CHANNELS else CHANNELS
    set_mode(mode)
    # Номера прошлого /chats — из другого списка: /add по ним положил бы чат в
    # каналы или наоборот.
    last_listing.clear()
    chosen = load_chats(mode)
    await event.reply(f"Режим: {mode_word(mode)}. Выбрано: {len(chosen)}.\n"
                      f"/chats — список {'каналов' if mode == CHANNELS else 'чатов'}, "
                      f"/add — добавить, /list — что выбрано.")


def fold(text: str) -> str:
    """Для поиска: без регистра и без разницы между ё и е."""
    return text.lower().replace("ё", "е")


def is_broadcast(dialog) -> bool:
    """Канал с постами — не группа и не личка. Чат при канале сюда не входит."""
    return bool(dialog.is_channel and not dialog.is_group)


@owner_only
async def on_chats(event):
    # Несколько слов — «или»: «/chats ютуб youtube» найдёт и то, и другое
    # написание. Регистр и ё/е не важны.
    words = fold(event.pattern_match.group(1) or "").split()
    channels = current_mode() == CHANNELS
    chosen = load_chats()
    last_listing.clear()
    rows = []
    async for d in user.iter_dialogs():
        # В каждом режиме — только своё: так канал не перепутать с чатом при нём.
        if is_broadcast(d) != channels:
            continue
        if words and not any(w in fold(d.name or "") for w in words):
            continue
        n = len(last_listing) + 1
        last_listing[n] = (d.id, d.name or str(d.id))
        mark = "✅ " if d.id in chosen else ""
        rows.append(f"{n}. {mark}{d.name}")
        if n >= 40:
            break
    head = f"Режим: {mode_word()}\n\n"
    await event.reply(head + ("\n".join(rows) or "Ничего не нашлось."))


def numbers(text: str) -> list[int]:
    return [int(x) for x in re.findall(r"\d+", text or "")]


@owner_only
async def on_add(event):
    if not last_listing:
        await event.reply("Сначала /chats, потом /add с номерами из списка.")
        return
    chats = load_chats()
    added = []
    for n in numbers(event.pattern_match.group(1)):
        if n in last_listing:
            cid, title = last_listing[n]
            chats[cid] = title
            added.append(title)
    save_chats(chats)
    await event.reply("Добавлено: " + ", ".join(added) if added else "Номера не совпали со списком /chats.")


@owner_only
async def on_list(event):
    chats = load_chats()
    if not chats:
        await event.reply(f"Режим: {mode_word()}. Пока ничего не выбрано. /chats → /add")
        return
    await event.reply(f"Режим: {mode_word()}\n\n"
                      + "\n".join(f"{i}. {t}" for i, t in enumerate(chats.values(), 1)))


@owner_only
async def on_remove(event):
    chats = load_chats()
    items = list(chats.items())
    removed = []
    for n in numbers(event.pattern_match.group(1)):
        if 1 <= n <= len(items):
            cid, title = items[n - 1]
            chats.pop(cid, None)
            removed.append(title)
    save_chats(chats)
    await event.reply("Убрано: " + ", ".join(removed) if removed else "Номера из /list не совпали.")


async def run_now(event, day, last=None, only=None):
    await event.reply("Собираю, это займёт минуту-другую…")
    try:
        _, report = await make_note(day, last or day, only)
    except Exception as e:
        log.exception("саммари по команде")
        report = f"Не получилось: {e}"
    await event.reply(report)


DATE_FORMS = re.compile(r"(\d{4})-(\d{1,2})-(\d{1,2})|(\d{1,2})\.(\d{1,2})(?:\.(\d{2,4}))?")


def dates(text: str) -> list:
    """Даты из текста: 2026-10-13, 13.10.2026, 13.10.26 или 13.10 — текущий год."""
    found = []
    this_year = datetime.now(TZ).year
    for m in DATE_FORMS.finditer(text or ""):
        try:
            if m.group(1):
                found.append(datetime(int(m.group(1)), int(m.group(2)), int(m.group(3))).date())
            else:
                year = int(m.group(6)) if m.group(6) else this_year
                if year < 100:
                    year += 2000
                found.append(datetime(year, int(m.group(5)), int(m.group(4))).date())
        except ValueError:
            continue  # 31.02 и прочее несуществующее
    return found


def which_chat(text: str) -> tuple[dict[int, str] | None, str | None]:
    """Номер чата из /list, если он стоит первым словом: «/period 1 15.09 30.09».

    Возвращает (чат или None, ошибку или None). Голое число без точки и дефиса —
    это номер, а не дата: даты всегда пишутся с разделителем.
    """
    first = (text or "").split(maxsplit=1)
    if not first or not re.fullmatch(r"\d+", first[0]):
        return None, None
    items = list(load_chats().items())
    n = int(first[0])
    if not 1 <= n <= len(items):
        return None, f"Чата с номером {n} нет. Номера — из /list."
    cid, title = items[n - 1]
    return {cid: title}, None


@owner_only
async def on_day(event):
    args = event.pattern_match.group(1)
    only, problem = which_chat(args)
    if problem:
        await event.reply(problem)
        return
    found = dates(args)
    if not found:
        await event.reply("Формат: /day 13.10, /day 2026-10-13 или с номером чата из /list: /day 1 13.10")
        return
    day = found[0]
    if day > datetime.now(TZ).date():
        await event.reply("Это будущее — сообщений там ещё нет.")
        return
    await run_now(event, day, only=only)


@owner_only
async def on_period(event):
    args = event.pattern_match.group(1)
    only, problem = which_chat(args)
    if problem:
        await event.reply(problem)
        return
    found = dates(args)
    if len(found) < 2:
        await event.reply("Формат: /period 01.10 07.10, /period 2026-10-01 2026-10-07 "
                          "или с номером чата из /list: /period 1 15.09 30.09")
        return
    first, last = sorted(found[:2])
    today = datetime.now(TZ).date()
    if first > today:
        await event.reply("Это будущее — сообщений там ещё нет.")
        return
    last = min(last, today)
    if (last - first).days + 1 > MAX_PERIOD_DAYS:
        await event.reply(f"Слишком длинный период: не больше {MAX_PERIOD_DAYS} дней за раз.")
        return
    await run_now(event, first, last, only)


async def reply_long(event, text: str):
    # Лимит сообщения в Telegram — 4096 символов; режем по границам абзацев.
    part = ""
    for block in text.split("\n\n"):
        if part and len(part) + len(block) + 2 > 4000:
            await event.reply(part, link_preview=False)
            part = ""
        part = f"{part}\n\n{block}" if part else block
    await event.reply(part[:4096], link_preview=False)


@owner_only
async def on_search(event):
    request = (event.pattern_match.group(1) or "").strip()
    if not request:
        await event.reply("Что искать? Например: /search превьюшер для ютуба")
        return
    await event.reply("Ищу по всем чатам, это займёт до минуты…")
    try:
        text = await search_chats(request)
    except Exception as e:
        log.exception("поиск")
        text = f"Не получилось: {e}"
    await reply_long(event, text)


@owner_only
async def on_problems(event):
    # /problems [номера из /list] [30д] — без номеров берём весь список текущего режима.
    arg = event.pattern_match.group(1) or ""
    days_m = re.search(r"\b(\d+)\s*(?:д|дн|дней|дня|d)\b", arg, re.I)
    days = int(days_m.group(1)) if days_m else PROBLEMS_DAYS
    nums = numbers(arg[:days_m.start()] + arg[days_m.end():] if days_m else arg)
    if not 1 <= days <= MAX_PERIOD_DAYS:
        await event.reply(f"Период — от 1 до {MAX_PERIOD_DAYS} дней.")
        return

    chats = load_chats()
    if not chats:
        await event.reply(f"{mode_word().capitalize()} не выбраны — добавьте их через /chats и /add.")
        return
    items = list(chats.items())
    if nums:
        bad = [n for n in nums if not 1 <= n <= len(items)]
        if bad:
            await event.reply(f"Нет таких номеров в /list: {', '.join(map(str, bad))}")
            return
        selected = dict(items[n - 1] for n in nums)
    else:
        selected = chats

    await event.reply(f"Ищу проблемы и боли в {len(selected)} шт. за {days} дн., "
                      f"это займёт несколько минут…")
    try:
        _, text = await make_problems(selected, days)
    except Exception as e:
        log.exception("проблемы")
        text = f"Не получилось: {e}"
    await reply_long(event, text)


def fine_buttons() -> list:
    """Кнопки черт: сначала те, что нарушаются чаще (по журналу), по две в ряд."""
    names = fines.traits(VAULT_DIR)
    try:
        log = (VAULT_DIR / fines.NOTE).read_text(encoding="utf-8")
    except OSError:
        log = ""
    names.sort(key=lambda n: -log.count(f"[[{n}]]"))
    fine_names[:] = names
    # все черты (раньше показывались только 16 — часть не помещалась); лимит Telegram — 100 кнопок
    btns = [Button.inline(n[:30], data=f"f:{i}") for i, n in enumerate(names[:60])]
    return [btns[i:i + 2] for i in range(0, len(btns), 2)]


fine_names: list[str] = []


@owner_only
async def on_fine(event):
    """/fine — кнопки; /fine шепот 3 — текстом с количеством."""
    arg = (event.pattern_match.group(1) or "").strip()
    if not arg:
        await event.reply("За что штраф?", buttons=fine_buttons())
        return
    m = re.match(r"(.+?)\s+(\d+)$", arg)
    what, count = (m.group(1), int(m.group(2))) if m else (arg, 1)
    trait = fines.find_trait(what, fines.traits(VAULT_DIR))
    if not trait:
        await event.reply(f"Не понял, какая черта: «{what}». Выбери:", buttons=fine_buttons())
        return
    await event.reply(await fines.add(VAULT_DIR, trait, what, count))


def sorter_sent(job: str) -> str:
    """Что сказать, отдав задание компьютеру: оно выполнится, когда тот на связи."""
    behind = sorter_queue.waiting()
    return (f"🧹 Передал на компьютер ({job}). Ответ придёт отсюда же, обычно за 15 секунд."
            + (f"\nВ очереди ещё {behind - 1}: компьютер, видимо, выключен — выполню, когда включится."
               if behind > 1 else ""))


@owner_only
async def on_sort(event):
    """/sort <просьба> — FileSorter --ask на компьютере: план, затем кнопки."""
    text = (event.pattern_match.group(1) or "").strip()
    if not text:
        await event.reply("Что сделать с файлами? Например: /sort картинки с котами переложи в 1Pictures\\Коты")
        return
    await event.reply(sorter_sent(f"план: {text[:60]}" + ("…" if len(text) > 60 else "")), parse_mode=None)
    sorter_queue.put("ask", text=text)


@owner_only
async def on_sort_run(event):
    sorter_queue.put("run")
    await event.reply(sorter_sent("уборка"))


@owner_only
async def on_sort_dry(event):
    sorter_queue.put("dry")
    await event.reply(sorter_sent("уборка без переноса"))


@owner_only
async def on_sort_undo(event):
    run = (event.pattern_match.group(1) or "").strip()
    if not run:
        await event.reply("Какой запуск вернуть? /sortundo fix-20261026-210000 — номер есть в ответе на уборку.")
        return
    sorter_queue.put("undo", run=run)
    await event.reply(sorter_sent(f"вернуть {run}"))


def queue_view():
    text, n = fines.queue(VAULT_DIR)
    try:
        items = fines.units((VAULT_DIR / fines.NOTE).read_text(encoding="utf-8"))
    except OSError:
        items = []
    # Каждый подход — своя кнопка, как цели дня: отрабатываешь в любом порядке.
    btns = [Button.inline(f"⬜ {fines.unit_label(u)} · {u['day'][8:10]}.{u['day'][5:7]}"[:60],
                          f"qu:{u['line']}".encode()) for u in items[:40]]
    rows = [btns[i:i + 2] for i in range(0, len(btns), 2)]
    if n:
        rows.append([Button.inline(f"✅ Сделал все ({n})", b"qa")])
    rows.append([Button.inline("⚠️ Ещё штраф", b"F"), Button.inline("« Меню", b"m")])
    return text, rows


@owner_only
async def on_queue(event):
    text, rows = queue_view()
    await event.respond(text, buttons=rows)


def goals_view():
    items = goals.today_list(VAULT_DIR)
    rows = [[Button.inline(f"{'✅' if ok else '⬜'} {k}. {g[:40]}", f"g:{k - 1}".encode())]
            for k, (g, ok, n) in enumerate(items[:12], 1)]
    rows.append([Button.inline("« Меню", b"m")])
    return goals.report(VAULT_DIR), rows


@owner_only
async def on_goals(event):
    """/goals — цели на сегодня кнопками; /goals 1) … 2) … — добавить."""
    arg = (event.pattern_match.group(1) or "").strip()
    if arg:
        n = await goals.add(VAULT_DIR, goals.parse(arg))
        if not n:
            await event.reply("Эти цели уже стоят на сегодня.")
    text, rows = goals_view()
    await event.respond(text, buttons=rows)


@owner_only
async def on_done(event):
    await event.reply(await fines.done(VAULT_DIR))


@owner_only
async def on_food(event):
    """/food — рацион на сегодня; /food завтра, /food пт, /food неделя."""
    arg = event.pattern_match.group(1) or ""
    await reply_long(event, food.food_report(VAULT_DIR, arg, datetime.now(TZ)))


FOOD_TRAIT = "Еда только в приёмы пищи"


def eat_buttons() -> list:
    b = [Button.inline(f"{i} {m}", f"e:{k}".encode())
         for k, (i, m) in enumerate(zip(["🌅", "🍲", "🌙", "🍪"], food.MEALS))]
    return [b[:2], b[2:], [Button.inline("« Меню", b"m")]]


async def eat(meal: str):
    """Записать приём → (текст, кнопки). Нарушение — кнопка штрафа, без автозаписи."""
    text, broken = await food.log_meal(VAULT_DIR, meal, datetime.now(TZ))
    rows = [[Button.inline("⚠️ Записать штраф", b"ef")]] if broken else []
    return text, rows + [[Button.inline("🍽 Еда сегодня", b"E"), Button.inline("« Меню", b"m")]]


@owner_only
async def on_eat(event):
    """/eat — кнопки приёмов; /eat обед — сразу записать."""
    arg = (event.pattern_match.group(1) or "").strip()
    meal = food.which_meal(arg) if arg else None
    if not meal:
        await event.reply("Что ешь? Запишу время.\n" + food.today_line(VAULT_DIR, datetime.now(TZ)),
                          buttons=eat_buttons())
        return
    text, rows = await eat(meal)
    await event.reply(text, buttons=rows)


@owner_only
async def on_mail(event):
    msg = await event.reply("Смотрю почту…")
    try:
        report = await mail.mail_report(STATE_DIR)
    except Exception as e:
        log.exception("/mail")
        report = f"Сводку почты получить не удалось: {e}"
    await msg.delete()
    await reply_long(event, report)


@owner_only
async def on_now(event):
    await run_now(event, datetime.now(TZ).date())


@owner_only
async def on_yesterday(event):
    await run_now(event, datetime.now(TZ).date() - timedelta(days=1))


# ---------- кнопки ----------
#
# Поверх тех же команд: всё, что делают кнопки, по-прежнему можно и текстом.
# В данных кнопки — короткий код (у Телеграма предел 64 байта):
#   m — меню, mode — сменить режим, P / p:N — выбор (свежий список / страница),
#   t:N:id — отметить пункт, l — мой список, i:id — пункт, x:id — убрать,
#   r:scope:preset — сводка, c:scope — свои даты; scope = «a» (весь список) или id.

PAGE = 10

# Диалоги текущего режима для «Выбрать» — грузятся при открытии, а не на каждой
# странице: сотни диалогов на каждое нажатие «▶» — это секунды ожидания.
pick_cache: list[tuple[int, str]] = []

# Ждём ли даты сообщением после «Свои даты»: для всего списка или одного пункта.
awaiting: str | None = None

PRESETS = [("today", "Сегодня"), ("yday", "Вчера"), ("7", "7 дней"), ("30", "30 дней"),
           ("mon", "Этот месяц"), ("pmon", "Прошлый месяц")]


def preset_span(code: str):
    today = datetime.now(TZ).date()
    if code == "today":
        return today, today
    if code == "yday":
        day = today - timedelta(days=1)
        return day, day
    if code == "7":
        return today - timedelta(days=6), today
    if code == "30":
        return today - timedelta(days=29), today
    if code == "mon":
        return today.replace(day=1), today
    if code == "pmon":
        last = today.replace(day=1) - timedelta(days=1)
        return last.replace(day=1), last
    raise ValueError(code)


def short(title: str, n: int = 40) -> str:
    return title if len(title) <= n else title[:n - 1] + "…"


def period_rows(scope: str) -> list:
    b = [Button.inline(label, f"r:{scope}:{code}".encode()) for code, label in PRESETS]
    return [b[0:2], b[2:4], b[4:6], [Button.inline("📅 Свои даты", f"c:{scope}".encode())]]


def menu_view():
    mode = current_mode()
    other = "каналы" if mode == CHATS else "чаты"
    chosen = load_chats()
    text = (f"Режим: {mode_word()}. Выбрано: {len(chosen)}.\n"
            f"Кнопки внизу — сводка по всему списку. По одному — через «Мой список».")
    rows = [[Button.inline(f"Режим: {mode_word()} ⇄ {other}", b"mode")],
            [Button.inline("➕ Выбрать", b"P"), Button.inline("📋 Мой список", b"l")]]
    return text, rows + period_rows("a") + PERSONAL_ROWS


# Личное: штрафы, рацион, почта — одним нажатием из /menu.
PERSONAL_ROWS = [[Button.inline("🎯 Цели дня", b"G")],
                 [Button.inline("⚠️ Штраф", b"F"), Button.inline("📋 Очередь штрафов", b"Q")],
                 [Button.inline("🍴 Поел", b"Ea"), Button.inline("🍽 Еда сегодня", b"E")],
                 [Button.inline("📬 Почта", b"M")],
                 [Button.inline("🧹 Уборка ПК", b"S"), Button.inline("👀 Уборка: что сделает", b"Sd")]]


async def load_pick() -> None:
    channels = current_mode() == CHANNELS
    pick_cache.clear()
    async for d in user.iter_dialogs(limit=300):
        if is_broadcast(d) == channels:
            pick_cache.append((d.id, d.name or str(d.id)))


def pick_view(page: int):
    chosen = load_chats()
    pages = max(1, (len(pick_cache) + PAGE - 1) // PAGE)
    page = max(0, min(page, pages - 1))
    rows = []
    for cid, title in pick_cache[page * PAGE:(page + 1) * PAGE]:
        mark = "✅" if cid in chosen else "▫️"
        rows.append([Button.inline(f"{mark} {short(title)}", f"t:{page}:{cid}".encode())])
    nav = []
    if page > 0:
        nav.append(Button.inline("◀", f"p:{page - 1}".encode()))
    nav.append(Button.inline(f"{page + 1} / {pages}", b"noop"))
    if page < pages - 1:
        nav.append(Button.inline("▶", f"p:{page + 1}".encode()))
    rows += [nav, [Button.inline("« Меню", b"m")]]
    if not pick_cache:
        text = f"Не нашлось ни одного {'канала' if current_mode() == CHANNELS else 'чата'}."
    else:
        text = f"Режим: {mode_word()}. Нажми, чтобы выбрать или убрать. Выбрано: {len(chosen)}."
    return text, rows


def list_view():
    chosen = load_chats()
    if not chosen:
        return (f"Режим: {mode_word()}. Пока ничего не выбрано.",
                [[Button.inline("➕ Выбрать", b"P")], [Button.inline("« Меню", b"m")]])
    rows = [[Button.inline(short(t), f"i:{cid}".encode())] for cid, t in chosen.items()]
    rows.append([Button.inline("« Меню", b"m")])
    return f"Режим: {mode_word()}. Выбрано: {len(chosen)}. Нажми на пункт — сводка только по нему.", rows


def item_view(cid: int):
    title = load_chats().get(cid)
    if title is None:
        return list_view()
    rows = period_rows(str(cid)) + [[Button.inline("🗑 Убрать из списка", f"x:{cid}".encode())],
                                    [Button.inline("« Мой список", b"l")]]
    return f"{title}\nСводка только по нему:", rows


async def show(event, view) -> None:
    text, rows = view
    try:
        await event.edit(text, buttons=rows)
    except MessageNotModifiedError:
        pass


async def run_scope(scope: str, first, last) -> None:
    """Сводка по кнопке: весь список (scope «a») или один пункт по id."""
    only = None
    if scope != "a":
        chosen = load_chats()
        cid = int(scope)
        if cid not in chosen:
            await bot.send_message(owner_id, "Этого пункта уже нет в списке.")
            return
        only = {cid: chosen[cid]}
    msg = await bot.send_message(owner_id, f"Собираю за {human_span(first, last)}, это минута-другая…")
    try:
        _, report = await make_note(first, last, only)
    except Exception as e:
        log.exception("саммари по кнопке")
        report = f"Не получилось: {e}"
    await msg.edit(report, buttons=[Button.inline("« Меню", b"m")])


async def on_button(event):
    global awaiting
    if event.sender_id != owner_id:
        await event.answer()
        return

    data = event.data.decode()
    if not data.startswith("c:"):
        awaiting = None

    # Кнопки под планом FileSorter — их поставил мост с компьютера; ответ
    # уходит обратно ему через очередь.
    if data.startswith(("s:a:", "s:c:")):
        job = data[4:]
        sorter_queue.put("apply" if data[2] == "a" else "cancel", id=job)
        await event.answer("Передал на компьютер")
        await event.edit(buttons=None)
        return

    if data.startswith("f:"):
        i = int(data[2:])
        if not fine_names:
            fine_buttons()
        if i >= len(fine_names):
            await event.answer("Список устарел, нажми /fine ещё раз")
            return
        await event.answer("Записываю…")
        await event.edit(await fines.add(VAULT_DIR, fine_names[i], "с телефона"),
                         buttons=[[Button.inline("⚠️ Ещё штраф", b"F"), Button.inline("📋 Очередь", b"Q")],
                                  [Button.inline("« Меню", b"m")]])
        return

    if data == "F":
        await event.answer()
        await show(event, ("За что штраф?", fine_buttons() + [[Button.inline("« Меню", b"m")]]))
        return
    if data == "G":
        await event.answer()
        await show(event, goals_view())
        return
    if data.startswith("g:"):
        hit = await goals.toggle(VAULT_DIR, int(data[2:]))
        await event.answer("Готово" if hit else "Список изменился — открой заново")
        await show(event, goals_view())
        return
    if data in ("Q", "D"):          # «D» — кнопка из старых сообщений меню
        await event.answer()
        await show(event, queue_view())
        return
    if data.startswith("qu:"):
        hit = await fines.done_unit(VAULT_DIR, int(data[3:]))
        await event.answer("Отмечено" if hit else "Журнал изменился — открой очередь заново")
        await show(event, queue_view())
        return
    if data in ("q1", "qa"):
        msg = (await fines.done_first(VAULT_DIR, 1) if data == "q1"
               else await fines.done(VAULT_DIR))
        await event.answer(msg)
        await show(event, queue_view())
        return
    if data in ("S", "Sd"):
        sorter_queue.put("run" if data == "S" else "dry")
        await event.answer()
        await event.respond(sorter_sent("уборка" if data == "S" else "уборка без переноса"))
        return
    if data == "Ea":
        await event.answer()
        await event.respond("Что ешь? Запишу время.\n" + food.today_line(VAULT_DIR, datetime.now(TZ)),
                            buttons=eat_buttons())
        return
    if data.startswith("e:"):
        await event.answer("Записываю…")
        text, rows = await eat(food.MEALS[int(data[2:])])
        await event.edit(text, buttons=rows)
        return
    if data == "ef":
        await event.answer("Записываю штраф…")
        await event.edit(await fines.add(VAULT_DIR, FOOD_TRAIT, f"еда вне приёма, {datetime.now(TZ):%H:%M}"),
                         buttons=[[Button.inline("📋 Очередь", b"Q"), Button.inline("« Меню", b"m")]])
        return
    if data == "E":
        await event.answer()
        await reply_long(event, food.food_report(VAULT_DIR, "", datetime.now(TZ)))
        return
    if data == "M":
        await event.answer("Смотрю почту…")
        try:
            report = await mail.mail_report(STATE_DIR)
        except Exception as e:
            log.exception("menu mail")
            report = f"Сводку почты получить не удалось: {e}"
        await reply_long(event, report)
        return

    if data == "noop":
        await event.answer()
    elif data == "m":
        await event.answer()
        await show(event, menu_view())
    elif data == "mode":
        set_mode(CHATS if current_mode() == CHANNELS else CHANNELS)
        last_listing.clear()
        pick_cache.clear()
        await event.answer(f"Режим: {mode_word()}")
        await show(event, menu_view())
    elif data == "P" or data.startswith("p:"):
        if data == "P" or not pick_cache:
            await event.answer("Загружаю список…")
            await load_pick()
        else:
            await event.answer()
        await show(event, pick_view(0 if data == "P" else int(data[2:])))
    elif data.startswith("t:"):
        _, page, cid = data.split(":")
        cid = int(cid)
        chosen = load_chats()
        if cid in chosen:
            chosen.pop(cid)
            await event.answer("Убрано")
        else:
            chosen[cid] = dict(pick_cache).get(cid, str(cid))
            await event.answer("Добавлено")
        save_chats(chosen)
        await show(event, pick_view(int(page)))
    elif data == "l":
        await event.answer()
        await show(event, list_view())
    elif data.startswith("i:"):
        await event.answer()
        await show(event, item_view(int(data[2:])))
    elif data.startswith("x:"):
        chosen = load_chats()
        chosen.pop(int(data[2:]), None)
        save_chats(chosen)
        await event.answer("Убрано из списка")
        await show(event, list_view())
    elif data.startswith("r:"):
        _, scope, code = data.split(":")
        first, last = preset_span(code)
        await event.answer("Собираю…")
        await run_scope(scope, first, last)
    elif data.startswith("c:"):
        awaiting = data[2:]
        await event.answer()
        await bot.send_message(owner_id, "Напиши даты сообщением: «15.09 30.09» — период, "
                                         "«13.10» — один день.")
    else:
        await event.answer()


async def on_text(event):
    """Даты после «Свои даты». Остальной простой текст бот не трогает."""
    global awaiting
    if event.sender_id != owner_id or awaiting is None:
        return
    found = dates(event.raw_text)
    if not found:
        await event.reply("Не вижу дат. Пример: 15.09 30.09 или 13.10")
        return
    first, last = sorted(found[:2]) if len(found) >= 2 else (found[0], found[0])
    today = datetime.now(TZ).date()
    if first > today:
        await event.reply("Это будущее — сообщений там ещё нет.")
        return
    last = min(last, today)
    if (last - first).days + 1 > MAX_PERIOD_DAYS:
        await event.reply(f"Слишком длинный период: не больше {MAX_PERIOD_DAYS} дней за раз.")
        return
    scope, awaiting = awaiting, None
    await run_scope(scope, first, last)


@owner_only
async def on_menu(event):
    text, rows = menu_view()
    await event.respond(text, buttons=rows)


@owner_only
async def on_help_menu(event):
    text, rows = menu_view()
    await event.respond(help_text(), buttons=rows)


async def main():
    global owner_id
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    STATE_DIR.mkdir(parents=True, exist_ok=True)

    await user.connect()
    if not await user.is_user_authorized():
        raise SystemExit("Аккаунт не авторизован: сначала запустите login.py")
    me = await user.get_me()
    owner_id = me.id  # бот слушается только владельца аккаунта
    await bot.start(bot_token=BOT_TOKEN)

    for pattern, handler in [
        (r"^/(?:start|menu)\b", on_menu),
        (r"^/help\b", on_help_menu),
        (r"^/mode(?:@\w+)?(?:\s+(.+))?$", on_mode),
        (r"^/chats(?:@\w+)?(?:\s+(.+))?$", on_chats),
        (r"^/add(?:@\w+)?(?:\s+(.+))?$", on_add),
        (r"^/remove(?:@\w+)?(?:\s+(.+))?$", on_remove),
        (r"^/list\b", on_list),
        (r"^/now\b", on_now),
        (r"^/yesterday\b", on_yesterday),
        (r"^/day(?:@\w+)?(?:\s+(.+))?$", on_day),
        (r"^/period(?:@\w+)?(?:\s+(.+))?$", on_period),
        (r"^/search(?:@\w+)?(?:\s+(.+))?$", on_search),
        (r"^/problems(?:@\w+)?(?:\s+(.+))?$", on_problems),
        (r"^/mail\b", on_mail),
        (r"^/food(?:@\w+)?(?:\s+(.+))?$", on_food),
        (r"^/eat(?:@\w+)?(?:\s+(.+))?$", on_eat),
        (r"^/fine(?:@\w+)?(?:\s+(.+))?$", on_fine),
        (r"^/done\b", on_done),
        (r"^/queue\b", on_queue),
        (r"^/goals(?:@\w+)?(?:\s+([\s\S]+))?$", on_goals),
        (r"^/sort(?:@\w+)?(?:\s+([\s\S]+))?$", on_sort),
        (r"^/sortnow\b", on_sort_run),
        (r"^/sortdry\b", on_sort_dry),
        (r"^/sortundo(?:@\w+)?(?:\s+(.+))?$", on_sort_undo),
    ]:
        bot.add_event_handler(handler, events.NewMessage(pattern=pattern))

    bot.add_event_handler(on_button, events.CallbackQuery())
    bot.add_event_handler(on_text, events.NewMessage(pattern=r"^(?!/)"))

    log.info("запущен: аккаунт %s, бот @%s", me.id, (await bot.get_me()).username)
    asyncio.create_task(scheduler())
    asyncio.create_task(goals_scheduler())
    asyncio.create_task(fines_scheduler())
    if mail.ENABLED:
        asyncio.create_task(mail_scheduler())
    await bot.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
