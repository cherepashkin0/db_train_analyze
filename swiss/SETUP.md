# Настройка сбора швейцарских данных на Hetzner

Проект лежит в `/home/myadmin/coding/db_train_analyze`, всё запускается от пользователя `myadmin`. `sudo` нужен только там, где он написан. `hetzner` — имя сервера из `~/.ssh/config`.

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
ssh hetzner
cat /etc/os-release
free -h
df -h /
```

Нужно: Ubuntu или Debian, от 2 ГБ RAM, свободное место по таблице в конце файла.

## 2. Базовая защита

Сначала убедитесь, что вход по SSH-ключу работает (вас не спрашивают пароль сервера). Только после этого отключайте вход по паролю.

```bash
sudo apt-get update && sudo apt-get upgrade -y
sudo apt-get install -y ufw unattended-upgrades ca-certificates curl git
sudo ufw limit OpenSSH
sudo ufw enable
```

```bash
echo "PasswordAuthentication no" | sudo tee /etc/ssh/sshd_config.d/00-no-password.conf
sudo systemctl reload ssh
```

Не закрывая текущую сессию, проверьте во втором окне, что `ssh hetzner` по-прежнему пускает.

Если на сервере уже работают сайты, перед `ufw enable` разрешите их порты (например `sudo ufw allow 80,443/tcp`).

`ufw limit` блокирует адрес после 6 и более подключений за 30 секунд: при таймауте SSH подождите минуту.

## 3. Установить Docker

Пропустите, если `docker compose version` уже работает. Иначе поставьте Docker Engine по [официальной инструкции](https://docs.docker.com/engine/install/ubuntu/), затем разрешите пользователю работать с ним:

```bash
sudo usermod -aG docker myadmin
sudo loginctl enable-linger myadmin
sudo systemctl restart user@$(id -u).service
```

Последняя команда нужна, чтобы пользовательские таймеры получили доступ к Docker. Она завершает процессы пользовательского systemd, включая сессии `tmux`: сначала сохраните в них работу. После неё зайдите по SSH заново.

## 4. Получить код

```bash
git clone -b feature/swiss-collector https://github.com/cherepashkin0/db_train_analyze.git ~/coding/db_train_analyze
cd ~/coding/db_train_analyze/swiss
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

Первый сбор забирает все дни, которые есть на странице набора (на 08.12.2026 их было 50, это больше 30 ГБ трафика), на сервере это около 45 секунд на день. Запуск в фоне:

```bash
docker compose run -d --name swiss-backfill collector sync
docker logs -f swiss-backfill
```

`Ctrl+C` останавливает только просмотр лога. После окончания уберите контейнер: `docker rm swiss-backfill`.
Если сбор прервался, повторите: загруженные дни пропускаются.

Задержки по всем загруженным дням:

```bash
docker compose run --rm collector report
```

## 7. Включить таймеры

```bash
mkdir -p ~/.config/systemd/user
cp deploy/*.service deploy/*.timer ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now swiss-collector.timer swiss-backup.timer
systemctl --user list-timers 'swiss-*'
```

Проверить сбор и бэкап прямо сейчас:

```bash
systemctl --user start swiss-collector.service
journalctl --user -u swiss-collector -n 20 --no-pager
systemctl --user start swiss-backup.service
ls -lh ~/backups/swiss
```

## 8. Проверить алерт

```bash
systemctl --user start swiss-notify@test
```

В Telegram должно прийти сообщение «Сбой на ...: test». Если нет: `journalctl --user -u swiss-notify@test`.

Алерт приходит, когда сбор или бэкап завершился ошибкой, в том числе когда самые свежие данные старше 3 дней. Если выключен весь сервер, алерта не будет.

## 9. Копия бэкапов вне сервера

Бэкапы лежат на том же диске и не спасут, если пропадёт сервер. Либо включите Backups в Hetzner Console (платно), либо время от времени забирайте копии на компьютер:

```powershell
scp "hetzner:backups/swiss/*.dump" C:\vsevolod\backups\
```

Восстановить копию (текущие таблицы будут заменены):

```bash
cd ~/coding/db_train_analyze/swiss
docker compose exec -T postgres pg_restore -U swiss -d swiss --clean --if-exists < ~/backups/swiss/ИМЯ.dump
```

## 10. Открыть дашборд

На компьютере:

```powershell
ssh -L 8503:127.0.0.1:8503 hetzner
```

Пока окно открыто, дашборд доступен на http://localhost:8503.

## Обновление кода

```bash
cd ~/coding/db_train_analyze
git pull
cd swiss
docker compose build
docker compose up -d dashboard
cp deploy/*.service deploy/*.timer ~/.config/systemd/user/
systemctl --user daemon-reload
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
