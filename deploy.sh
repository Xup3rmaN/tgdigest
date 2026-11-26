#!/usr/bin/env bash
# Выкладка на сервер: bash deploy.sh user@example.org
# Копирует код, обновляет зависимости и перезапускает службу.
# Секреты (tgdigest.env) и сессии (state/) не трогает.
#
# У deploy урезанный sudo: без пароля разрешены только
# `systemctl start|stop|restart tgdigest.service` (дословно, с .service)
# и команды от имени tgdigest. Поэтому юнит в /etc/systemd скрипт не ставит —
# если tgdigest.service изменился, его ставит администратор.
set -euo pipefail
HOST="${1:?укажите сервер: bash deploy.sh user@example.org}"
DIR=/opt/tgdigest
FILES="digest.py sorter_queue.py mail.py food.py fines.py goals.py login.py requirements.txt tgdigest.service tgdigest.env.example"

# Прошлая версия кода остаётся рядом, digest.py.prev: если на сервере правили
# что-то мимо репозитория, оно не пропадёт молча.
ssh "$HOST" "cp -p $DIR/digest.py $DIR/digest.py.prev 2>/dev/null || true"
scp $FILES "$HOST:$DIR/"
ssh "$HOST" bash -s <<REMOTE
set -euo pipefail
cd $DIR
chmod 640 $FILES
venv/bin/python -m py_compile digest.py
venv/bin/pip install -q -r requirements.txt
if ! cmp -s tgdigest.service /etc/systemd/system/tgdigest.service; then
  echo "ВНИМАНИЕ: tgdigest.service отличается от установленного — попросите администратора обновить юнит."
fi
sudo -n /usr/bin/systemctl restart tgdigest.service
sleep 10
systemctl show tgdigest -p ActiveState,SubState,NRestarts
# py_compile ловит только синтаксис. Если бот падает при запуске, systemd крутит
# перезапуски, и статус «activating/auto-restart» легко проглядеть — говорим громко
# и показываем ошибку запуска.
if [ "\$(systemctl show tgdigest -p SubState --value)" != "running" ]; then
  echo
  echo "!!! БОТ НЕ ЗАПУСТИЛСЯ — падает при старте. Ошибка:"
  sudo -n -u tgdigest bash -c "set -a; . ./tgdigest.env; set +a; timeout 20 venv/bin/python digest.py" 2>&1 | tail -15 || true
  exit 1
fi
echo "Бот работает."
REMOTE
