#!/bin/sh
# Отправляет в Telegram сообщение о сбое юнита. Аргумент: имя юнита.
set -eu

unit="${1:-test}"
env_file="$(dirname "$0")/../.env"

read_env() {
    sed -n "s/^$1=//p" "$env_file" | tr -d '\r' | head -n 1
}

token="$(read_env TELEGRAM_BOT_TOKEN)"
chat_id="$(read_env TELEGRAM_CHAT_ID)"
if [ -z "$token" ] || [ -z "$chat_id" ]; then
    echo "TELEGRAM_BOT_TOKEN или TELEGRAM_CHAT_ID не заданы в $env_file" >&2
    exit 1
fi

log="$(journalctl --user -u "$unit.service" -n 15 --no-pager -o cat 2>/dev/null | tail -c 2000)"

curl --fail --silent --show-error --max-time 30 \
    --data-urlencode "chat_id=$chat_id" \
    --data-urlencode "text=Сбой на $(hostname): $unit
$log" \
    "https://api.telegram.org/bot$token/sendMessage" >/dev/null
