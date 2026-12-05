#!/usr/bin/env bash
set -e
echo "=== BLOOMY VPS 1-Click Docker Deploy ==="
if ! command -v docker >/dev/null 2>&1; then
  curl -fsSL https://get.docker.com | sh
fi
if [ ! -f .env ]; then
  cp .env.example .env
  echo "Создан файл .env — заполните BOT_TOKEN, ADMIN_CHAT_ID, ADMIN_USER_IDS и запустите скрипт снова."
  exit 1
fi
for var in BOT_TOKEN ADMIN_CHAT_ID ADMIN_USER_IDS WEBAPP_URL; do
  if ! grep -Eq "^${var}=.+" .env; then
    echo "В .env не заполнено поле ${var}. Заполните его и запустите скрипт снова."
    exit 1
  fi
done
python3 scripts/sync_config.py || true
docker compose up -d --build
echo "Готово! Бот и API работают 24/7. Проверка: curl http://127.0.0.1:8080/health"
