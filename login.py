"""Первый вход в ваш аккаунт Telegram. Запускается один раз, вручную, по SSH:

    cd /opt/tgdigest
    sudo -u tgdigest bash -c 'set -a; . ./tgdigest.env; venv/bin/python login.py'

Спросит телефон, код из Telegram и пароль двухэтапной проверки (если включён),
и сохранит сессию в state/user.session. Этот файл — полный доступ к аккаунту:
он лежит в папке, которую читает только tgdigest.
"""

import os
from pathlib import Path

from telethon.sync import TelegramClient

state = Path(os.environ.get("STATE_DIR", "state"))
state.mkdir(parents=True, exist_ok=True)

with TelegramClient(str(state / "user"), int(os.environ["TG_API_ID"]), os.environ["TG_API_HASH"]) as client:
    me = client.get_me()
    print(f"Готово: вошли как {me.first_name} (id {me.id}). Сессия: {state / 'user.session'}")
