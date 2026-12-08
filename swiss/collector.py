"""Сбор фактических данных о поездах Швейцарии в PostgreSQL.

Источник: opentransportdata.swiss (набор Ist-Daten).

    python collector.py sync              # загрузить все дни, которых нет в базе
    python collector.py sync --limit 1    # только среди самого свежего дня
    python collector.py report            # задержки по всем загруженным дням

Подключение к базе берётся из переменных PGHOST, PGUSER, PGPASSWORD, PGDATABASE.
"""
import argparse
import csv
import re
import shutil
import sys
import tempfile
import urllib.request
from datetime import date, datetime
from pathlib import Path

import psycopg

DATASET_URL = "https://data.opentransportdata.swiss/en/dataset/ist-daten-v2"
# SBB считает поезд пунктуальным, если он опоздал меньше чем на 3 минуты.
LATE_SECONDS = 180
# Если самый свежий день в базе старше, значит сбор сломался.
MAX_AGE_DAYS = 3
LOCK_ID = 7_310_001

SCHEMA = """
CREATE TABLE IF NOT EXISTS stops (
    day date NOT NULL, trip text, operator text, category text, line text,
    station text, planned_arrival timestamp, status text, delay_s integer,
    cancelled boolean NOT NULL, pass_through boolean NOT NULL);
CREATE INDEX IF NOT EXISTS stops_day ON stops (day);
CREATE TABLE IF NOT EXISTS daily_stats (
    day date NOT NULL, category text NOT NULL, station text NOT NULL,
    stops integer NOT NULL, cancelled integer NOT NULL, arrivals integer NOT NULL,
    on_time integer NOT NULL, delay_sum_s bigint NOT NULL, delay_max_s integer,
    PRIMARY KEY (day, category, station));
CREATE TABLE IF NOT EXISTS loaded_days (
    day date PRIMARY KEY, stops integer NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT now());
"""

# Только измеренные или оценённые времена: прогноз и "неизвестно" не считаем.
AGGREGATE = """
INSERT INTO daily_stats
SELECT day, category, station,
    count(*),
    count(*) FILTER (WHERE cancelled),
    count(*) FILTER (WHERE measured),
    count(*) FILTER (WHERE measured AND delay_s < %(late)s),
    coalesce(sum(delay_s) FILTER (WHERE measured), 0),
    max(delay_s) FILTER (WHERE measured)
FROM (
    SELECT *, (NOT cancelled AND NOT pass_through AND delay_s IS NOT NULL
               AND status IN ('REAL', 'GESCHAETZT')) AS measured
    FROM stops WHERE day = %(day)s
) AS s
GROUP BY day, category, station
"""


def fetch(url):
    request = urllib.request.Request(url, headers={"User-Agent": "delay-collector/0.2"})
    return urllib.request.urlopen(request, timeout=120)


def available_days():
    """Возвращает {дата: ссылка на CSV} со страницы набора данных."""
    with fetch(DATASET_URL) as response:
        page = response.read().decode("utf-8")
    links = {
        date.fromisoformat(day): url
        for url, day in re.findall(
            r'href="(https://data\.opentransportdata\.swiss/[^"]+/'
            r'(\d{4}-\d{2}-\d{2})_istdaten\.csv)"',
            page,
        )
    }
    if not links:
        raise RuntimeError("На странице набора данных не нашлось ссылок на файлы.")
    return links


def download(url, target):
    with fetch(url) as response, target.open("wb") as out:
        shutil.copyfileobj(response, out, 1024 * 1024)
        expected = response.headers.get("Content-Length")
    if expected and target.stat().st_size != int(expected):
        raise RuntimeError("Файл скачался не полностью.")


def parse_time(text):
    if not text:
        return None
    fmt = "%d.%m.%Y %H:%M:%S" if text.count(":") == 2 else "%d.%m.%Y %H:%M"
    return datetime.strptime(text, fmt)


def train_stops(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source, delimiter=";"):
            if row["PRODUKT_ID"].lower() != "zug":
                continue
            planned = parse_time(row["ANKUNFTSZEIT"])
            actual = parse_time(row["AN_PROGNOSE"])
            delay = None
            if planned and actual:
                delay = int((actual - planned).total_seconds())
                # После полуночи у части поездов дата факта отстаёт на сутки.
                if delay < -43200:
                    delay += 86400
            yield (
                row["FAHRT_BEZEICHNER"],
                row["BETREIBER_ABK"],
                row["VERKEHRSMITTEL_TEXT"],
                row["LINIEN_TEXT"],
                row["HALTESTELLEN_NAME"],
                planned,
                row["AN_PROGNOSE_STATUS"],
                delay,
                row["FAELLT_AUS_TF"].lower() == "true",
                row["DURCHFAHRT_TF"].lower() == "true",
            )


def load_day(db, day, path):
    """Загружает день одной транзакцией: либо весь, либо ничего."""
    with db.transaction(), db.cursor() as cur:
        for table in ("stops", "daily_stats", "loaded_days"):
            cur.execute(f"DELETE FROM {table} WHERE day = %s", (day,))
        count = 0
        with cur.copy(
            "COPY stops (day, trip, operator, category, line, station, planned_arrival,"
            " status, delay_s, cancelled, pass_through) FROM STDIN"
        ) as copy:
            for stop in train_stops(path):
                copy.write_row((day, *stop))
                count += 1
        if not count:
            raise RuntimeError("В файле нет ни одной остановки поезда.")
        cur.execute(AGGREGATE, {"day": day, "late": LATE_SECONDS})
        cur.execute("INSERT INTO loaded_days (day, stops) VALUES (%s, %s)", (day, count))
    return count


def sync(db, limit=None):
    if not db.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_ID,)).fetchone()[0]:
        raise SystemExit("Другой запуск сбора ещё работает.")
    links = available_days()
    loaded = {row[0] for row in db.execute("SELECT day FROM loaded_days")}
    wanted = sorted(links)[-limit:] if limit else sorted(links)
    missing = [day for day in wanted if day not in loaded]
    print(f"Дней на странице: {len(links)}, к загрузке: {len(missing)}", flush=True)

    failed = []
    for number, day in enumerate(missing, 1):
        try:
            with tempfile.TemporaryDirectory() as folder:
                path = Path(folder) / f"{day}.csv"
                download(links[day], path)
                count = load_day(db, day, path)
            print(f"[{number}/{len(missing)}] {day}: {count} остановок", flush=True)
        except Exception as error:  # остальные дни всё равно загружаем
            failed.append(day)
            print(f"[{number}/{len(missing)}] {day}: ОШИБКА {error}", flush=True)

    newest = db.execute("SELECT max(day) FROM loaded_days").fetchone()[0]
    if failed:
        raise SystemExit(f"Не загрузились дни: {', '.join(map(str, failed))}")
    if newest is None or (date.today() - newest).days > MAX_AGE_DAYS:
        raise SystemExit(f"Данные устарели: самый свежий день в базе {newest}.")


SUMMARY = """
SELECT {group} AS name,
    sum(arrivals) AS arrivals,
    round(100.0 * sum(on_time) / nullif(sum(arrivals), 0), 1) AS on_time_pct,
    round(sum(delay_sum_s) / 60.0 / nullif(sum(arrivals), 0), 2) AS avg_delay_min,
    round(100.0 * sum(cancelled) / sum(stops), 2) AS cancelled_pct
FROM daily_stats GROUP BY 1 HAVING sum(arrivals) >= {minimum}
ORDER BY {order} LIMIT {limit}
"""


def table(db, title, group, order="1", minimum=1, limit=40):
    query = SUMMARY.format(group=group, order=order, minimum=minimum, limit=limit)
    print(f"\n{title}")
    print(f"{'':32}{'прибытий':>10}{'вовремя %':>11}{'сред. мин':>11}{'отмены %':>10}")
    for name, arrivals, on_time, average, cancelled in db.execute(query):
        print(f"{str(name)[:31]:32}{arrivals:>10}{on_time:>11}{average:>11}{cancelled:>10}")


def report(db):
    first, last, days = db.execute(
        "SELECT min(day), max(day), count(*) FROM loaded_days"
    ).fetchone()
    if not days:
        raise SystemExit("В базе пока нет данных, сначала выполните sync.")
    print(f"Период {first} .. {last}, дней: {days}")
    table(db, "Всего", "'все поезда'")
    table(db, "По дням", "day", limit="ALL")
    table(db, "По дням недели (1 = понедельник)", "extract(isodow FROM day)::int")
    table(db, "По типам поездов", "category", "2 DESC", minimum=1000, limit=15)
    table(db, "Худшие станции", "station", "3", minimum=100 * days, limit=15)
    print("\nИсточник данных: opentransportdata.swiss")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["sync", "report"])
    parser.add_argument("--limit", type=int, help="смотреть только N самых свежих дней")
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")

    with psycopg.connect(autocommit=True) as db:
        db.execute(SCHEMA)
        if args.command == "sync":
            sync(db, args.limit)
        else:
            report(db)


if __name__ == "__main__":
    main()
