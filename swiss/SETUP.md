# Настройка сбора швейцарских данных на Hetzner

Все команды выполняются на сервере под `root`, если не сказано другое. `IP` замените на адрес сервера.

## 0. На вашем компьютере: отправить ветку на GitHub

Репозиторий публичный. Файл `swiss/.env` в git не попадает.

```powershell
git -C C:\vsevolod\coding\db_train_analyze add swiss
git -C C:\vsevolod\coding\db_train_analyze update-index --chmod=+x swiss/deploy/backup.sh swiss/deploy/notify.sh
git -C C:\vsevolod\coding\db_train_analyze commit -m "swiss train data collector"
git -C C:\vsevolod\coding\db_train_analyze push -u origin feature/swiss-collector
```

## 1. Проверить сервер

```bash
ssh root@IP
cat /etc/os-release
free -h
df -h /
```

Нужно: Ubuntu или Debian, от 2 ГБ RAM, свободное место по таблице в конце файла.

## 2. Базовая защита

Сначала убедитесь, что вход по SSH-ключу работает (вас не спрашивают пароль сервера). Только после этого отключайте вход по паролю.

```bash
apt-get update && apt-get upgrade -y
apt-get install -y ufw unattended-upgrades ca-certificates curl git
ufw allow OpenSSH
ufw enable
```

```bash
echo "PasswordAuthentication no" > /etc/ssh/sshd_config.d/00-no-password.conf
systemctl reload ssh
```

Не закрывая текущую сессию, проверьте во втором окне, что `ssh root@IP` по-прежнему пускает.

Если на сервере уже работают сайты, перед `ufw enable` разрешите их порты (например `ufw allow 80,443/tcp`).

## 3. Установить Docker

Официальный репозиторий ([инструкция](https://docs.docker.com/engine/install/)):

```bash
. /etc/os-release
install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/$ID/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/$ID $VERSION_CODENAME stable" > /etc/apt/sources.list.d/docker.list
apt-get update
apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin docker-buildx-plugin
docker compose version
```

## 4. Получить код

```bash
git clone -b feature/swiss-collector https://github.com/cherepashkin0/db_train_analyze.git /opt/db_train_analyze
cd /opt/db_train_analyze/swiss
```

## 5. Создать бота и файл `.env`

1. В Telegram напишите `@BotFather`, команда `/newbot`. Сохраните токен.
2. Напишите своему новому боту любое сообщение.
3. Откройте в браузере `https://api.telegram.org/bot<ТОКЕН>/getUpdates` и найдите `"chat":{"id":...}`.

```bash
cp .env.example .env
chmod 600 .env
openssl rand -hex 24
nano .env
```

Впишите результат `openssl` в `SWISS_DB_PASSWORD`, затем токен и chat id. Пароль задаётся один раз при создании базы: смена в `.env` потом не поменяет его в PostgreSQL.

## 6. Первый запуск

```bash
docker compose up -d --build --wait postgres dashboard
```

Первый сбор забирает все дни, которые есть на странице набора (на 08.12.2026 их было 50, это больше 30 ГБ трафика), и идёт несколько часов. Запускайте внутри `tmux`, чтобы обрыв SSH его не остановил:

```bash
apt-get install -y tmux
tmux new -s sync
docker compose run --rm collector sync
```

Отсоединиться: `Ctrl+B`, затем `D`. Вернуться: `tmux attach -t sync`.
Если запуск прервался, повторите команду: загруженные дни пропускаются.

Задержки по всем загруженным дням:

```bash
docker compose run --rm collector report
```

## 7. Включить таймеры

```bash
cp deploy/*.service deploy/*.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now swiss-collector.timer swiss-backup.timer
systemctl list-timers 'swiss-*'
```

Проверить сбор и бэкап прямо сейчас:

```bash
systemctl start swiss-collector.service
journalctl -u swiss-collector -n 20 --no-pager
systemctl start swiss-backup.service
ls -lh /var/backups/swiss
```

## 8. Проверить алерт

```bash
systemctl start swiss-notify@test
```

В Telegram должно прийти сообщение «Сбой на ...: test». Если нет: `journalctl -u swiss-notify@test`.

Алерт приходит, когда сбор или бэкап завершился ошибкой, в том числе когда самые свежие данные старше 3 дней. Если выключен весь сервер, алерта не будет.

## 9. Копия бэкапов вне сервера

Бэкапы лежат на том же диске и не спасут, если пропадёт сервер. Либо включите Backups в Hetzner Console (платно), либо время от времени забирайте копии на компьютер:

```powershell
scp "root@IP:/var/backups/swiss/*.dump" C:\vsevolod\backups\
```

Восстановить копию (текущие таблицы будут заменены):

```bash
cd /opt/db_train_analyze/swiss
docker compose exec -T postgres pg_restore -U swiss -d swiss --clean --if-exists < /var/backups/swiss/ИМЯ.dump
```

## 10. Открыть дашборд

На компьютере:

```powershell
ssh -L 8503:127.0.0.1:8503 root@IP
```

Пока окно открыто, дашборд доступен на http://localhost:8503.

## Обновление кода

```bash
cd /opt/db_train_analyze
git pull
cd swiss
docker compose build
docker compose up -d dashboard
cp deploy/*.service deploy/*.timer /etc/systemd/system/
systemctl daemon-reload
```

## Место на диске

Измерено на дне 07.12.2026, за год это оценка:

| Что | За день | За год |
|---|---|---|
| База PostgreSQL | около 21 МБ | около 8 ГБ |
| Один бэкап (хранится 7) | прирост около 1,6 МБ | 7 копий по 0,6 ГБ, около 4 ГБ |
| Временный CSV во время загрузки | около 0,7 ГБ | не накапливается |
| Образы Docker | | 1–2 ГБ |

Достаточно 20 ГБ свободного места на первый год.
