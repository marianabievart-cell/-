"""Функции этапов проекта «Аналитика мобильного приложения ВкусВилл».

Поток данных:
  data/events.csv + data/orders.csv  ->  SQLite (raw)  ->  проверки качества  ->  сессии и заказы  ->  витрины (SQL)
  ->  CSV для DataLens (+ необязательная публикация в PostgreSQL, откуда DataLens обновляется сам)

Каждая функция - один шаг DAG. Без Airflow запускается командой: python dags/vkusvill_pipeline.py
На этапе MVP источником служат два локальных файла (заглушка); при подключении реального источника меняется только шаг extract_raw.
"""
import io
import logging
import os
import re
import sqlite3
from pathlib import Path

log = logging.getLogger(__name__)

BASE = Path(os.environ.get("VV_BASE", Path(__file__).resolve().parent.parent))
EVENTS_CSV = Path(os.environ.get("VV_EVENTS", BASE / "data" / "events.csv"))
ORDERS_CSV = Path(os.environ.get("VV_ORDERS", BASE / "data" / "orders.csv"))
OUT = Path(os.environ.get("VV_OUT", BASE / "output"))
SQL_PATH = BASE / "sql" / "marts.sql"
DB_PATH = OUT / "vkusvill.db"
PG_DSN = os.environ.get("VV_PG_DSN", "")          # например postgresql://user:pass@host:5432/db; пусто = не публиковать

SESSION_GAP_MIN = 30                               # пауза между событиями, после которой начинается новая сессия
REVENUE_SPEC_MAX = 1000                            # по описанию данных выручка с товара лежит в диапазоне 10-1000
EVENT_COLS = ["datetime", "user_id", "event_name", "page", "product_id", "order_id"]
ORDER_COLS = ["datetime", "user_id", "product_id", "order_id", "revenue"]
EVENT_NAMES = {"view", "click", "add", "purchase"}
PAGES = {"main_page", "search", "catalog", "recommendations", "pdp", "cart"}

PAGE_RU = {"main_page": "Главная", "search": "Поиск", "catalog": "Каталог", "recommendations": "Рекомендации",
           "pdp": "Карточка товара", "cart": "Корзина", "direct": "Без просмотра входной страницы"}

# какие столбцы и под каким названием уходят в DataLens (понятные названия вместо технических)
EXPORTS = {
    "orders_enriched": ("Заказы", {
        "order_date": "Дата", "order_dt": "Дата и время заказа", "order_hour": "Час заказа", "week_start": "Неделя (с понедельника)",
        "order_id": "Номер заказа", "user_id": "Покупатель", "product_id": "Товар", "revenue": "Выручка, у.е.", "orders_cnt": "Заказов",
        "is_first_order_ru": "Первый заказ покупателя", "entry_page": "Тип страницы", "add_page": "Страница добавления в корзину",
        "revenue_flag_ru": "Выручка выше заявленного диапазона"}),
    "mart_funnel_by_page": ("Воронка_по_страницам", {
        "date": "Дата", "entry_page": "Тип страницы", "sessions": "Сессий", "sessions_click": "Сессий с кликом в карточку товара",
        "sessions_add": "Сессий с добавлением в корзину", "sessions_purchase": "Сессий с заказом"}),
    "mart_funnel_long": ("Воронка_по_шагам", {
        "date": "Дата", "entry_page": "Тип страницы", "step_no": "Номер шага", "step": "Шаг воронки", "sessions": "Сессий"}),
    "mart_add_by_place": ("Добавления_в_корзину", {
        "date": "Дата", "add_page": "Тип страницы", "sessions_add": "Сессий с добавлением", "sessions_order": "Из них закончились заказом"}),
    "mart_daily": ("Метрики_по_дням", {
        "date": "Дата", "sessions": "Сессий", "active_users": "Активных пользователей", "sessions_add": "Сессий с добавлением",
        "orders": "Заказов", "gmv": "GMV, у.е.", "buyers": "Покупателей с заказами", "new_buyers": "Новых покупателей",
        "avg_check": "Средний чек, у.е.", "items_per_order": "Товаров в заказе (среднее)"}),
}


def _conn():
    OUT.mkdir(parents=True, exist_ok=True)
    return sqlite3.connect(DB_PATH)


def _read_sql_blocks():
    text = SQL_PATH.read_text(encoding="utf-8")
    parts = re.split(r"^-- name:\s*(\w+)\s*$", text, flags=re.M)[1:]
    return dict(zip(parts[::2], parts[1::2]))


# ---------- шаг 1: загрузка сырых данных ----------
def extract_raw(**_):
    """Читает events.csv и orders.csv (заглушка источника) и кладёт их как есть в SQLite: raw_events, raw_orders."""
    import pandas as pd
    for p in (EVENTS_CSV, ORDERS_CSV):
        if not p.exists():
            raise FileNotFoundError(f"Нет файла {p}")
    ev, od = pd.read_csv(EVENTS_CSV), pd.read_csv(ORDERS_CSV)
    for name, df, cols in (("events", ev, EVENT_COLS), ("orders", od, ORDER_COLS)):
        miss = set(cols) - set(df.columns)
        if miss:
            raise ValueError(f"В {name}.csv нет столбцов: {sorted(miss)}")
    with _conn() as c:
        ev.to_sql("raw_events", c, if_exists="replace", index=False)
        od.to_sql("raw_orders", c, if_exists="replace", index=False)
    log.info("Загружено сырых данных: событий %s, заказов %s", len(ev), len(od))
    return {"events": len(ev), "orders": len(od)}


# ---------- шаг 2: проверки качества и очистка ----------
def validate_and_clean(**_):
    """Проверяет данные, помечает аномалии и сохраняет очищенные таблицы clean_events и clean_orders.

    Критичные проблемы останавливают DAG (ошибка), аномалии, которые не ломают расчёт, только помечаются флагами и пишутся в лог.
    """
    import pandas as pd
    with _conn() as c:
        ev = pd.read_sql("SELECT * FROM raw_events", c)
        od = pd.read_sql("SELECT * FROM raw_orders", c)
    rep = {}
    ev["datetime"] = pd.to_datetime(ev["datetime"], errors="coerce")
    od["datetime"] = pd.to_datetime(od["datetime"], errors="coerce")
    rep["bad_datetime"] = int(ev.datetime.isna().sum() + od.datetime.isna().sum())
    if rep["bad_datetime"]:
        raise ValueError(f"Не распознаны даты в {rep['bad_datetime']} строках")
    # --- критичные проверки ---
    bad_ev = set(ev.event_name.unique()) - EVENT_NAMES
    bad_pg = set(ev.page.unique()) - PAGES
    if bad_ev or bad_pg:
        raise ValueError(f"Неизвестные события {bad_ev} или страницы {bad_pg}")
    if od.order_id.duplicated().any():
        raise ValueError(f"В orders дубли order_id: {int(od.order_id.duplicated().sum())} - GMV будет завышен")
    if (od.revenue <= 0).any() or od.revenue.isna().any():
        raise ValueError("В orders есть пропущенная или неположительная выручка")
    # --- связь событий и заказов ---
    pur = ev[ev.event_name == "purchase"]
    rep["purchases_without_order"] = int((~pur.order_id.isin(od.order_id)).sum())
    rep["orders_without_purchase_event"] = int((~od.order_id.isin(pur.order_id)).sum())
    rep["purchase_events_dup_order"] = int(pur.order_id.duplicated().sum())
    share_orphans = (rep["purchases_without_order"] + rep["orders_without_purchase_event"]) / max(len(od), 1)
    if share_orphans > 0.05:
        raise ValueError(f"События и заказы не стыкуются: {rep}")
    chk = pur.merge(od, on="order_id", suffixes=("_e", "_o"))
    rep["order_mismatch_user_product_time"] = int(((chk.user_id_e != chk.user_id_o) | (chk.product_id_e != chk.product_id_o)
                                                   | (chk.datetime_e != chk.datetime_o)).sum())
    # --- аномалии, которые только помечаем ---
    rep["events_exact_duplicates_removed"] = int(ev.duplicated().sum())
    ev = ev.drop_duplicates()
    rep["events_not_sorted_by_time"] = bool(not ev.datetime.is_monotonic_increasing)   # порядок в файле не хронологический
    od["revenue_above_spec"] = (od.revenue > REVENUE_SPEC_MAX).astype(int)
    rep["revenue_above_1000_orders"] = int(od.revenue_above_spec.sum())
    rep["revenue_above_1000_excess_sum"] = round(float((od.revenue - REVENUE_SPEC_MAX).clip(lower=0).sum()), 2)
    rep["orders_with_several_items"] = int((od.groupby("order_id").size() > 1).sum())
    rep["rows_user_id_out_of_range"] = int(((ev.user_id < 1) | (ev.user_id > 10000)).sum())
    ev["datetime"] = ev["datetime"].dt.strftime("%Y-%m-%d %H:%M:%S")
    od["datetime"] = od["datetime"].dt.strftime("%Y-%m-%d %H:%M:%S")
    with _conn() as c:
        ev.to_sql("clean_events", c, if_exists="replace", index=False)
        od.to_sql("clean_orders", c, if_exists="replace", index=False)
    log.info("Проверки качества: %s", rep)
    return rep


# ---------- шаг 3: сессии и обогащённые заказы ----------
def build_sessions(**_):
    """Склеивает события в сессии, определяет место входа и привязывает заказы к сессиям (fact_sessions, orders_enriched)."""
    import pandas as pd
    with _conn() as c:
        ev = pd.read_sql("SELECT * FROM clean_events", c, parse_dates=["datetime"])
        od = pd.read_sql("SELECT * FROM clean_orders", c, parse_dates=["datetime"])
    ev["row"] = range(len(ev))
    # порядок в файле не хронологический, поэтому сортируем; при равных секундах оставляем порядок из файла
    ev = ev.sort_values(["user_id", "datetime", "row"]).reset_index(drop=True)
    gap = ev.groupby("user_id").datetime.diff()
    ev["sid"] = ((gap.isna()) | (gap > pd.Timedelta(minutes=SESSION_GAP_MIN))).cumsum()
    g = ev.groupby("sid")
    first = g.first()
    ses = pd.DataFrame({"user_id": first.user_id, "session_start": g.datetime.min(), "session_end": g.datetime.max()})
    # место входа: страница первого просмотра; если сессия начинается сразу с клика/добавления - «direct»
    ses["entry_page"] = first.page.where((first.event_name == "view") & (first.page != "cart"), "direct")
    for name in ("click", "add", "purchase"):
        col = {"click": "has_click", "add": "has_add", "purchase": "has_purchase"}[name]
        ses[col] = (ev[ev.event_name == name].groupby("sid").size().reindex(ses.index).fillna(0) > 0).astype(int)
    ses["add_page"] = ev[ev.event_name == "add"].groupby("sid").page.first().reindex(ses.index)
    ses["orders_cnt"] = ev[ev.event_name == "purchase"].groupby("sid").size().reindex(ses.index).fillna(0).astype(int)
    ses["duration_sec"] = (ses.session_end - ses.session_start).dt.total_seconds().astype(int)
    ses["session_date"] = ses.session_start.dt.strftime("%Y-%m-%d")
    ses = ses.reset_index().rename(columns={"sid": "session_id"})
    no_add = int(((ses.has_purchase == 1) & (ses.has_add == 0)).sum())
    ses["session_start"] = ses.session_start.dt.strftime("%Y-%m-%d %H:%M:%S")
    ses["session_end"] = ses.session_end.dt.strftime("%Y-%m-%d %H:%M:%S")

    # заказы -> сессии (через событие purchase с тем же order_id)
    sid_of_order = ev[ev.event_name == "purchase"].drop_duplicates("order_id").set_index("order_id").sid
    o = od.copy()
    o["session_id"] = o.order_id.map(sid_of_order)
    s_idx = ses.set_index("session_id")
    o["entry_page"] = o.session_id.map(s_idx.entry_page).fillna("direct")
    o["add_page"] = o.session_id.map(s_idx.add_page)
    o = o.sort_values(["datetime", "order_id"]).reset_index(drop=True)
    o["is_first_order"] = (o.groupby("user_id").cumcount() == 0).astype(int)
    o["order_dt"] = o.datetime.dt.strftime("%Y-%m-%d %H:%M:%S")
    o["order_date"] = o.datetime.dt.strftime("%Y-%m-%d")
    o["order_hour"] = o.datetime.dt.hour
    o["week_start"] = (o.datetime.dt.normalize() - pd.to_timedelta(o.datetime.dt.day_of_week, unit="D")).dt.strftime("%Y-%m-%d")
    o["orders_cnt"] = 1
    o = o.drop(columns=["datetime"])
    with _conn() as c:
        ses.to_sql("fact_sessions", c, if_exists="replace", index=False)
        o.to_sql("orders_enriched", c, if_exists="replace", index=False)
    log.info("Сессий %s (покупки без добавления в корзину: %s), заказов привязано к сессиям %s из %s",
             len(ses), no_add, int(o.session_id.notna().sum()), len(o))
    return {"sessions": len(ses), "orders": len(o)}


# ---------- шаг 4: витрины на SQL ----------
def build_marts(**_):
    """Выполняет sql/marts.sql: пересобирает витрины (каждый запуск - с нуля, поэтому повторный запуск безопасен)."""
    blocks = _read_sql_blocks()
    with _conn() as c:
        for name, sql in blocks.items():
            c.execute(f"DROP TABLE IF EXISTS {name}")
            c.executescript(sql)
            n = c.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
            log.info("Витрина %s: %s строк", name, n)
    return list(blocks)


# ---------- шаг 5: выгрузка для DataLens ----------
def _export_frames():
    import pandas as pd
    out = {}
    with _conn() as c:
        for table, (fname, cols) in EXPORTS.items():
            df = pd.read_sql(f"SELECT * FROM {table}", c)
            if table == "orders_enriched":
                df["is_first_order_ru"] = df.is_first_order.map({1: "Да", 0: "Нет"})
                df["revenue_flag_ru"] = df.revenue_above_spec.map({1: "Да", 0: "Нет"})
            for col in ("entry_page", "add_page"):
                if col in df.columns:
                    df[col] = df[col].map(PAGE_RU).fillna("Нет добавления")
            out[table] = (fname, df[list(cols)].rename(columns=cols))
    return out


def export_for_datalens(**_):
    """Сохраняет витрины в CSV с понятными русскими названиями столбцов и в один Excel-файл."""
    import pandas as pd
    frames = _export_frames()
    with pd.ExcelWriter(OUT / "vkusvill_marts.xlsx", engine="openpyxl") as xw:
        for table, (fname, df) in frames.items():
            df.to_csv(OUT / f"{fname}.csv", index=False)
            if len(df) < 100000:
                df.to_excel(xw, sheet_name=fname[:31], index=False)
            log.info("Файл %s.csv: %s строк", fname, len(df))
    return [f for f, _ in frames.values()]


# ---------- шаг 6 (необязательный): публикация в PostgreSQL ----------
def publish_to_postgres(**_):
    """Если задана переменная VV_PG_DSN, заливает витрины в PostgreSQL, откуда DataLens обновляет дашборд автоматически.
    Без DSN шаг ничего не делает (на MVP DataLens работает с загруженными CSV)."""
    if not PG_DSN:
        log.info("VV_PG_DSN не задана - публикация в PostgreSQL пропущена (MVP: используются CSV-файлы)")
        return "skipped"
    import pandas as pd
    import psycopg2
    types = {"int64": "BIGINT", "float64": "DOUBLE PRECISION", "object": "TEXT", "str": "TEXT"}
    conn = psycopg2.connect(PG_DSN)
    try:
        with conn, conn.cursor() as cur:
            for table, (fname, df) in _export_frames().items():
                ddl = ", ".join(f'"{c}" {types.get(str(t), "TEXT")}' for c, t in df.dtypes.items())
                cur.execute(f'DROP TABLE IF EXISTS "{fname}"')
                cur.execute(f'CREATE TABLE "{fname}" ({ddl})')
                buf = io.StringIO()
                df.to_csv(buf, index=False, header=False)
                buf.seek(0)
                cur.copy_expert(f'COPY "{fname}" FROM STDIN WITH (FORMAT csv)', buf)
                log.info("PostgreSQL: таблица %s, строк %s", fname, len(df))
    finally:
        conn.close()
    return "published"


def log_success(**_):
    """Итоговое сообщение с главными цифрами."""
    import pandas as pd
    with _conn() as c:
        t = pd.read_sql("SELECT COUNT(*) AS orders, ROUND(SUM(revenue),2) AS gmv, COUNT(DISTINCT user_id) AS buyers FROM orders_enriched", c).iloc[0]
        f = pd.read_sql("SELECT SUM(sessions) s, SUM(sessions_add) a, SUM(sessions_purchase) p FROM mart_funnel_by_page", c).iloc[0]
    log.info("Пайплайн выполнен успешно: заказов %d, GMV %.2f, покупателей %d; конверсия сессий в добавление %.1f%%, в заказ %.1f%%",
             t.orders, t.gmv, t.buyers, 100 * f.a / f.s, 100 * f.p / f.s)


STEPS = (extract_raw, validate_and_clean, build_sessions, build_marts, export_for_datalens, publish_to_postgres, log_success)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    for step in STEPS:
        step()
