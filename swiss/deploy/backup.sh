#!/bin/sh
# Резервная копия базы. Хранит 7 последних файлов.
set -eu
umask 077

backup_dir="${BACKUP_DIR:-$HOME/backups/swiss}"
cd "$(dirname "$0")/.."
mkdir -p "$backup_dir"

target="$backup_dir/swiss-$(date +%Y%m%d-%H%M%S).dump"
docker compose exec -T postgres pg_dump -U swiss -Fc swiss >"$target.part"
mv "$target.part" "$target"

# Имена начинаются с даты, поэтому сортировка по имени = по времени.
ls -1 "$backup_dir"/swiss-*.dump | sort -r | tail -n +8 | xargs -r rm --
echo "Готово: $target"
