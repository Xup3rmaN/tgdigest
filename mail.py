"""Почта → сводка в Telegram.

Ящик читается по IMAP только на чтение (EXAMINE + BODY.PEEK): письма остаются
непрочитанными, ничего не удаляется. Смотрятся все папки, кроме спама, корзины,
отправленных и черновиков: Mail.ru сам раскладывает уведомления VK в
«Социальные сети», а покупки и рассылки — по своим папкам.

Новые письма с прошлой сводки делятся на:
  * сообщения VK и Авито — кто и что написал, без подвалов писем;
  * события Авито (заказы, объявления) — одной-двумя строками;
  * рассылки (List-Unsubscribe / Precedence: bulk) — только счётчик;
  * остальное — по отправителям, одинаковые письма свёрнуты в «×N».

Без MAIL_USER модуль выключен.
"""

import asyncio
import base64
import email
import html
import imaplib
import json
import logging
import os
import re
from datetime import datetime, time, timedelta
from email.header import decode_header, make_header
from email.message import Message
from email.utils import parseaddr, parsedate_to_datetime
from pathlib import Path
from zoneinfo import ZoneInfo

log = logging.getLogger("tgdigest.mail")

MAIL_USER = os.environ.get("MAIL_USER", "").strip()
MAIL_PASSWORD = os.environ.get("MAIL_APP_PASSWORD", "")
MAIL_HOST = os.environ.get("MAIL_IMAP_HOST", "imap.mail.ru")
# Пусто — все папки, кроме служебных. Иначе — названия через запятую.
MAIL_FOLDERS = [f.strip() for f in os.environ.get("MAIL_FOLDERS", "").split(",") if f.strip()]
TZ = ZoneInfo(os.environ.get("TZ_NAME", "UTC"))
# Когда присылать сводку: утром и вечером — в те же часы, что проверка VK и Макса.
MAIL_TIMES = [time.fromisoformat(t.strip())
              for t in os.environ.get("MAIL_TIMES", "09:00,20:00").split(",") if t.strip()]
# Сколько показывать из текста уведомления: длинное сообщение всё равно
# лучше открыть в самом VK или Авито.
SNIPPET_LINES = 4
SNIPPET_CHARS = 350
# Сколько последних сообщений одного собеседника показывать, остальные — счётчиком.
PER_PEER = int(os.environ.get("MAIL_PER_PEER", "3"))
# Первая сводка по папке не тащит всю её историю — только последние письма.
FIRST_RUN_LIMIT = 30

ENABLED = bool(MAIL_USER and MAIL_PASSWORD)

# Отправители уведомлений, которые показываем с текстом: домен → подпись.
NOTIFIERS = {
    "vk.com": "VK", "vk.ru": "VK", "vkontakte.ru": "VK",
    "avito.ru": "Авито",
}

# Папки, которые не читаем: по флагу из LIST или по имени.
SKIP_FLAGS = {"\\junk", "\\trash", "\\sent", "\\drafts", "\\noselect"}
SKIP_NAMES = {"спам", "spam", "junk", "корзина", "trash", "отправленные", "sent",
              "черновики", "drafts", "исходящие", "outbox"}

# Строки-подвалы уведомлений: кнопки, отписки, реклама приложения.
BOILERPLATE = re.compile(
    r"^(ответить|перейти\b.*|открыть\b.*|посмотреть\b.*|оставьте отзыв.*|"
    r"ещё \d+ сообщени\w*|отключить уведомления.*|.*вы получили это письмо.*|"
    r".*если у вас возникли вопросы.*|установить мобильное приложение|"
    r".*отписаться.*|.*не отвечайте на это письмо.*|.*это письмо отправлено.*|"
    r"авито|вконтакте|vk|скачать приложение.*|.*служба поддержки.*)$",
    re.I)
# Оплата и подписки. Тревога — то, после чего могут списать деньги или отключить услугу.
PAY_STRONG = re.compile(
    r"пробн\w* (период|верси|доступ)|бесплатн\w* период|free trial|trial (ends|ending|expires|will end)|"
    r"your trial|будет списан|спишем|автопродлен|автоматическ\w* продлен|продление подписки|"
    r"требует продления|приостановлен|will be charged|upcoming (payment|charge|renewal)|"
    r"payment failed|failed payment|не удалось (списать|оплатить)|недостаточно средств",
    re.I)
# Слабые признаки: у рассылок («акция заканчивается») — только в теме письма.
PAY_WEAK = re.compile(r"истекает|истёк|заканчивается|подходит к концу|renew|expires|expiring|ends soon|списание", re.I)
# Обычные платежи и чеки — без тревоги.
PAY_ANY = re.compile(
    r"\bчек\b|кассов\w* чек|квитанци|оплат|платеж|платёж|счёт на|счет на|invoice|receipt|"
    r"payment|подписк|subscription|billing|списан",
    re.I)
CARD = re.compile(
    r"(карт\w*|card)[^\n]{0,40}?(\*{2,}|•{2,}|x{2,}|ending in|оканчивающ\w*)\s?\d{4}|"
    r"(\*{2,}|•{2,})\s?\d{4}|привязанн\w* карт|card on file|payment method on file|способ оплаты",
    re.I)
AMOUNT = re.compile(r"(?:[$€£]\s?\d[\d\s]*(?:[.,]\d{1,2})?|\d[\d\s]*(?:[.,]\d{1,2})?\s?(?:₽|руб\w*|RUB|USD|EUR|\$|€))")

# Невидимые символы-заполнители: Авито добивает ими превью письма.
INVISIBLE = re.compile("[⠀​-‏⁠﻿͏­ㅤ]")


# ---------- состояние: последний UID по каждой папке ----------

def state_file(state_dir: Path) -> Path:
    return state_dir / "mail_state.json"


def load_state(state_dir: Path) -> dict:
    try:
        return json.loads(state_file(state_dir).read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        pass
    # Переход со старой версии: там был один UID для «Входящих».
    try:
        uid = int((state_dir / "mail_last_uid.txt").read_text().strip())
        return {"INBOX": {"uid": uid, "validity": None}}
    except (FileNotFoundError, ValueError):
        return {}


def save_state(state_dir: Path, state: dict) -> None:
    state_file(state_dir).write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")


# ---------- имена папок (IMAP modified UTF-7) ----------

def decode_folder(name: str) -> str:
    def repl(m):
        chunk = m.group(1)
        if not chunk:
            return "&"
        b = chunk.replace(",", "/")
        b += "=" * (-len(b) % 4)
        return base64.b64decode(b).decode("utf-16-be")
    return re.sub(r"&([A-Za-z0-9+,]*)-", repl, name)


LIST_LINE = re.compile(r'\((?P<flags>[^)]*)\) (?P<delim>"[^"]*"|NIL) (?P<name>.+)')


def list_folders(box: imaplib.IMAP4_SSL) -> list[tuple[str, str]]:
    """[(имя для IMAP, читаемое имя)] — папки, которые смотрим."""
    typ, data = box.list()
    out = []
    for raw in data or []:
        line = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)
        m = LIST_LINE.match(line)
        if not m:
            continue
        flags = {f.lower() for f in m["flags"].split()}
        name = m["name"].strip()
        if name.startswith('"') and name.endswith('"'):
            name = name[1:-1]
        human = decode_folder(name)
        if MAIL_FOLDERS:
            if human in MAIL_FOLDERS or name in MAIL_FOLDERS:
                out.append((name, human))
            continue
        if flags & SKIP_FLAGS or human.split("/")[-1].lower() in SKIP_NAMES:
            continue
        out.append((name, human))
    return out


# ---------- разбор письма ----------

def header(msg: Message, name: str) -> str:
    raw = msg.get(name)
    if not raw:
        return ""
    try:
        return str(make_header(decode_header(raw))).strip()
    except Exception:
        return str(raw).strip()


def html_to_text(raw: str) -> str:
    raw = re.sub(r"(?is)<(script|style|head).*?</\1>", " ", raw)
    raw = re.sub(r"(?i)<br\s*/?>|</p>|</div>|</tr>|</td>|</h\d>|</li>", "\n", raw)
    raw = re.sub(r"<[^>]+>", " ", raw)
    return html.unescape(raw)


def body_text(msg: Message) -> str:
    """Текст письма: text/plain, а если его нет — text/html без разметки."""
    plain, rich = [], []
    for part in msg.walk() if msg.is_multipart() else [msg]:
        if part.get_content_maintype() == "multipart" or part.get_filename():
            continue
        ctype = part.get_content_type()
        if ctype not in ("text/plain", "text/html"):
            continue
        payload = part.get_payload(decode=True) or b""
        charset = part.get_content_charset() or "utf-8"
        try:
            text = payload.decode(charset, errors="replace")
        except LookupError:
            text = payload.decode("utf-8", errors="replace")
        (plain if ctype == "text/plain" else rich).append(text)
    return "\n".join(plain) if plain else html_to_text("\n".join(rich))


def clean_lines(text: str, subject: str) -> list[str]:
    """Строки по существу: без невидимых заполнителей, подвалов и повтора темы."""
    text = INVISIBLE.sub("", text)
    seen, out = {subject.strip().lower()}, []
    for line in text.splitlines():
        line = re.sub(r"[ \t ]+", " ", line).strip(" .")
        if not line or BOILERPLATE.match(line) or line.lower() in seen:
            continue
        # Первая строка часто начинается с повтора темы — срезаем его.
        if line.lower().startswith(subject.lower()) and len(line) > len(subject):
            line = line[len(subject):].strip(" .:—-")
        seen.add(line.lower())
        out.append(line)
    return out


def snippet(lines: list[str]) -> str:
    text = "\n".join(lines[:SNIPPET_LINES])
    if len(text) > SNIPPET_CHARS:
        text = text[:SNIPPET_CHARS].rsplit(" ", 1)[0] + "…"
    elif len(lines) > SNIPPET_LINES:
        text += " …"
    return text


def peer(subject: str, lines: list[str]) -> str:
    """Кто написал: из темы «Новое сообщение от …», иначе из первых строк текста.
    У Авито первая строка — «Объявление …», имя собеседника идёт следом."""
    m = re.search(r"сообщени\w* от (.+)$", subject, re.I)
    if m:
        return m.group(1).strip()
    rest = [l for l in lines if not l.lower().startswith("объявление")]
    return (rest[0] if rest else subject)[:60]


def notifier(addr: str) -> str | None:
    domain = addr.rsplit("@", 1)[-1].lower()
    for d, label in NOTIFIERS.items():
        if domain == d or domain.endswith("." + d):
            return label
    return None


def is_bulk(msg: Message) -> bool:
    return bool(msg.get("List-Unsubscribe")) or \
        (msg.get("Precedence", "").lower() in ("bulk", "list", "junk"))


def classify(raw: bytes, folder: str = "") -> dict:
    msg = email.message_from_bytes(raw)
    name, addr = parseaddr(header(msg, "From"))
    when = None
    try:
        when = parsedate_to_datetime(msg.get("Date"))
    except Exception:
        pass
    subject = INVISIBLE.sub("", header(msg, "Subject")).strip() or "(без темы)"
    item = {"from": name or addr, "addr": addr, "subject": subject, "when": when,
            "source": notifier(addr), "folder": folder}
    lines = clean_lines(body_text(msg), subject)
    # Уведомления VK/Авито тоже приходят с List-Unsubscribe — проверяем их первыми.
    if item["source"]:
        item["text"] = snippet(lines)
        item["kind"] = "message" if re.search(r"сообщени", subject, re.I) else "event"
        item["peer"] = peer(subject, lines)
        return item
    # Оплата — до рассылок: письма о конце пробного периода тоже бывают с «отписаться».
    body = "\n".join(lines)[:6000]
    bulk = is_bulk(msg)
    if (PAY_STRONG.search(subject) or PAY_STRONG.search(body) or PAY_WEAK.search(subject)
            or (not bulk and PAY_WEAK.search(body))):
        item["kind"] = "pay_alert"
    elif PAY_ANY.search(subject) or (not bulk and PAY_ANY.search(body)):
        item["kind"] = "payment"
    elif bulk:
        item["kind"] = "bulk"
    else:
        item["kind"] = "other"
    if item["kind"] == "pay_alert":
        # Цитата: лучше строка, где и признак списания, и сумма; потом любой сильный, потом слабый.
        hit = next((l for l in lines if PAY_STRONG.search(l) and AMOUNT.search(l)), "") \
            or next((l for l in lines if PAY_STRONG.search(l)), "") \
            or next((l for l in lines if PAY_WEAK.search(l)), "")
        item["text"] = hit[:200] + ("…" if len(hit) > 200 else "")
        amount = AMOUNT.search(subject) or AMOUNT.search(hit) or AMOUNT.search(body)
        item["amount"] = re.sub(r"\s+", " ", amount.group(0)).strip() if amount else ""
        item["card"] = bool(CARD.search(body))
    return item


# ---------- IMAP ----------

def fetch_new(state_dir: Path) -> tuple[list[dict], dict]:
    """Письма новее запомненных UID во всех папках. Возвращает (письма, новое состояние)."""
    state = load_state(state_dir)
    box = imaplib.IMAP4_SSL(MAIL_HOST, 993)
    items = []
    try:
        box.login(MAIL_USER, MAIL_PASSWORD)
        for name, human in list_folders(box):
            typ, _ = box.select(f'"{name}"', readonly=True)
            if typ != "OK":
                log.warning("папка %s не открылась", human)
                continue
            validity = (box.response("UIDVALIDITY")[1] or [None])[0]
            validity = validity.decode() if isinstance(validity, bytes) else validity
            seen = state.get(name, {})
            # UIDVALIDITY сменился — старые номера писем больше ничего не значат.
            last = seen.get("uid", 0) if seen.get("validity") in (None, validity) else 0
            typ, data = box.uid("search", None, f"UID {last + 1}:*")
            uids = [int(u) for u in (data[0] or b"").split() if int(u) > last]
            if not last:
                uids = uids[-FIRST_RUN_LIMIT:]
            for uid in uids:
                # BODY.PEEK — не ставит флаг «прочитано».
                typ, parts = box.uid("fetch", str(uid), "(BODY.PEEK[])")
                raw = next((p[1] for p in parts if isinstance(p, tuple)), None)
                if raw:
                    items.append(classify(raw, human))
            state[name] = {"uid": max(uids, default=last), "validity": validity}
        return items, state
    finally:
        try:
            box.logout()
        except Exception:
            pass


# ---------- сводка ----------

def stamp(item: dict) -> str:
    return item["when"].astimezone(TZ).strftime("%d.%m %H:%M") if item["when"] else ""


def by_time(items: list[dict]) -> list[dict]:
    return sorted(items, key=lambda i: i["when"].timestamp() if i["when"] else 0)


THEME = re.compile(r"^(.*?)(?:\s+(?:за|для|от|по|на|с|№|#))?\s*[(\[]?\d")


def theme(subject: str) -> str:
    m = THEME.match(subject)
    return (m.group(1).strip(" .:—-") if m and m.group(1).strip() else subject).strip()


def grouped_senders(items: list[dict]) -> list[str]:
    """Письма одного отправителя — одной строкой: «отправитель ×N — темы»."""
    groups: dict[str, list[dict]] = {}
    for i in items:
        groups.setdefault(i["from"], []).append(i)
    rows = []
    for sender, group in sorted(groups.items(), key=lambda g: -len(g[1])):
        # Тема до первого числа: «Реестр платежей за 2026-10-13 …» и «…за 2026-10-14 …» — одна тема.
        themes = list(dict.fromkeys(theme(i["subject"]) for i in group))
        topic = "; ".join(themes[:2]) + ("; …" if len(themes) > 2 else "")
        count = f" ×{len(group)}" if len(group) > 1 else ""
        rows.append(f"▸ {sender}{count} — {topic}")
    return rows


def render(items: list[dict]) -> str:
    if not items:
        return "📭 Почта: новых писем нет."
    out = [f"📬 Почта: {len(items)} новых"]

    alerts = by_time([i for i in items if i["kind"] == "pay_alert"])
    if alerts:
        out.append(f"\n⚠️ **Оплата и подписки — внимание ({len(alerts)})**")
        # Одинаковые напоминания (тот же отправитель и тема) — одной строкой, последнее по времени.
        same: dict[tuple, list[dict]] = {}
        for i in alerts:
            same.setdefault((i["from"], i["subject"]), []).append(i)
        for group in same.values():
            i = group[-1]
            count = f" ×{len(group)}" if len(group) > 1 else ""
            tags = " · ".join(t for t in (i["amount"], "💳 карта привязана" if i["card"] else "") if t)
            out.append(f"▸ {stamp(i)} {i['from']}{count} — {i['subject']}" + (f" — {tags}" if tags else "")
                       + (f"\n«{i['text']}»" if i["text"] and i["text"] != i["subject"] else ""))

    for source, icon in (("VK", "💬"), ("Авито", "🛒")):
        msgs = by_time([i for i in items if i["source"] == source and i["kind"] == "message"])
        events = by_time([i for i in items if i["source"] == source and i["kind"] == "event"])
        if msgs:
            out.append(f"\n{icon} **{source} — сообщения ({len(msgs)})**")
            # Не больше PER_PEER последних от одного собеседника: банк, пишущий
            # по десять раз на дню, не должен вытеснять живых людей.
            hidden: dict[str, int] = {}
            for p in dict.fromkeys(i["peer"] for i in msgs):
                n = sum(1 for i in msgs if i["peer"] == p)
                if n > PER_PEER:
                    hidden[p] = n - PER_PEER
            shown = []
            for i in reversed(msgs):
                if sum(1 for s in shown if s["peer"] == i["peer"]) < PER_PEER:
                    shown.append(i)
            for i in reversed(shown):
                out.append(f"▸ {stamp(i)}\n{i['text']}" if i["text"] else f"▸ {stamp(i)} {i['subject']}")
            for p, n in hidden.items():
                out.append(f"▸ …и ещё {n} от {p}")
        if events:
            out.append(f"\n📦 **{source} — события ({len(events)})**")
            for i in events:
                first = i["text"].split("\n")[0] if i["text"] else ""
                out.append(f"▸ {stamp(i)} {i['subject']}" + (f" — {first}" if first else ""))

    payments = [i for i in items if i["kind"] == "payment"]
    if payments:
        out.append(f"\n💳 **Платежи и чеки ({len(payments)})**")
        out += grouped_senders(payments)

    other = [i for i in items if i["kind"] == "other"]
    if other:
        out.append(f"\n✉️ **Письма ({len(other)})**")
        out += grouped_senders(other)

    bulk = [i for i in items if i["kind"] == "bulk"]
    if bulk:
        senders = ", ".join(dict.fromkeys(i["from"] for i in bulk))
        if len(senders) > 250:
            senders = senders[:250].rsplit(",", 1)[0] + ", …"
        out.append(f"\n🗞 Рассылки: {len(bulk)} ({senders})")
    return "\n".join(out)


async def mail_report(state_dir: Path) -> str:
    if not ENABLED:
        return "Почта не настроена: впишите MAIL_USER и MAIL_APP_PASSWORD в tgdigest.env."
    items, state = await asyncio.to_thread(fetch_new, state_dir)
    save_state(state_dir, state)
    return render(items)


def next_run(now: datetime) -> datetime:
    today = [datetime.combine(now.date(), t, now.tzinfo) for t in MAIL_TIMES]
    upcoming = [r for r in today if r > now]
    return min(upcoming) if upcoming else today[0] + timedelta(days=1)
