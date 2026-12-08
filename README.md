# Data Pipeline for Deutsche Bahn Delay Analysis
Demo will be available at [https://bahn.codezauber.de/](https://bahn.codezauber.de)


## Локальный запуск

Нужны Docker Desktop и около 8 ГБ свободной памяти.

1. Скопируйте `.env.example` в `.env` и заполните. Ключи API берутся на developers.deutschebahn.com (подписка на **Timetables**).
2. `docker compose up -d --build`
3. Airflow: http://localhost:8080 (логин и пароль из `.env`), включите DAG `db_train_medallion_pipeline`.
4. Дашборд: http://localhost:8502

Все порты открыты только на этом компьютере. Остановить: `docker compose down` (данные сохраняются в Docker volumes).
