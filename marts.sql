-- Витрины для дашборда (SQLite). Исходные таблицы строит Python-шаг build_sessions:
--   fact_sessions   - одна строка = одна сессия пользователя (пауза > 30 минут начинает новую сессию)
--   orders_enriched - одна строка = один заказ (с флагами и привязкой к сессии)
-- Каждый блок "-- name: <имя>" создаёт таблицу с таким именем.

-- name: mart_funnel_by_page
-- Воронка по месту входа в приложение: сессии -> добавление -> заказ. Все счётчики складываемые, доли считаются как сумма / сумма.
CREATE TABLE mart_funnel_by_page AS
SELECT session_date AS date, entry_page,
       COUNT(*)           AS sessions,
       SUM(has_click)     AS sessions_click,
       SUM(has_add)       AS sessions_add,
       SUM(has_purchase)  AS sessions_purchase
FROM fact_sessions
GROUP BY session_date, entry_page;

-- name: mart_funnel_long
-- Та же воронка «длинным» списком шагов - удобно строить в DataLens столбчатую диаграмму по шагам.
CREATE TABLE mart_funnel_long AS
SELECT date, entry_page, 1 AS step_no, 'Зашли на страницу'    AS step, sessions          AS sessions FROM mart_funnel_by_page UNION ALL
SELECT date, entry_page, 2,           'Добавили в корзину',            sessions_add              FROM mart_funnel_by_page UNION ALL
SELECT date, entry_page, 3,           'Оформили заказ',                sessions_purchase         FROM mart_funnel_by_page;

-- name: mart_add_by_place
-- Где именно добавляют в корзину и как часто такие добавления заканчиваются заказом.
CREATE TABLE mart_add_by_place AS
SELECT session_date AS date, add_page,
       COUNT(*)          AS sessions_add,
       SUM(has_purchase) AS sessions_order
FROM fact_sessions
WHERE has_add = 1
GROUP BY session_date, add_page;

-- name: mart_daily
-- Дневные метрики продукта: активность и деньги.
CREATE TABLE mart_daily AS
WITH s AS (
    SELECT session_date AS date, COUNT(*) AS sessions, COUNT(DISTINCT user_id) AS active_users, SUM(has_add) AS sessions_add
    FROM fact_sessions GROUP BY session_date
), o AS (
    SELECT order_date AS date,
           COUNT(DISTINCT order_id)                           AS orders,
           ROUND(SUM(revenue), 2)                             AS gmv,
           COUNT(DISTINCT user_id)                            AS buyers,
           SUM(is_first_order)                                AS new_buyers,
           ROUND(SUM(revenue) / COUNT(DISTINCT order_id), 2)  AS avg_check,
           ROUND(1.0 * COUNT(*) / COUNT(DISTINCT order_id), 3) AS items_per_order
    FROM orders_enriched GROUP BY order_date
)
SELECT s.date, s.sessions, s.active_users, s.sessions_add,
       COALESCE(o.orders, 0) AS orders, COALESCE(o.gmv, 0) AS gmv, COALESCE(o.buyers, 0) AS buyers,
       COALESCE(o.new_buyers, 0) AS new_buyers, o.avg_check, o.items_per_order
FROM s LEFT JOIN o ON o.date = s.date
ORDER BY s.date;
