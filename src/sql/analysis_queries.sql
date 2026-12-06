-- AI-assisted (Claude Code, Anthropic), 2026-12-06
-- Analytical queries over the SQLite store. src/r/01_sql_eda.R runs each
-- block (split on "-- name:") and saves the result to outputs/tables/sql_<name>.csv

-- name: store_overview
SELECT 'ratings (5-core)' AS tbl, COUNT(*) AS n_rows FROM ratings
UNION ALL SELECT 'users (5-core)', COUNT(*) FROM users
UNION ALL SELECT 'items (5-core)', COUNT(*) FROM items WHERE in_5core = 1
UNION ALL SELECT 'items (catalogue)', COUNT(*) FROM items
UNION ALL SELECT 'review text sample', COUNT(*) FROM review_text_sample;

-- name: rating_distribution
SELECT rating,
       COUNT(*) AS n,
       ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM ratings), 2) AS pct
FROM ratings
GROUP BY rating
ORDER BY rating;

-- name: top_items
SELECT i.title, i.platform, i.item_type,
       COUNT(*)              AS n_ratings,
       ROUND(AVG(r.rating),2) AS avg_rating
FROM ratings r
JOIN items i ON i.item_idx = r.item_idx
GROUP BY r.item_idx
ORDER BY n_ratings DESC
LIMIT 15;

-- name: platform_summary
SELECT i.platform,
       COUNT(DISTINCT r.item_idx) AS n_items,
       COUNT(*)                   AS n_ratings,
       ROUND(AVG(r.rating), 3)    AS avg_rating,
       ROUND(AVG(i.price), 2)     AS avg_price
FROM ratings r
JOIN items i ON i.item_idx = r.item_idx
GROUP BY i.platform
ORDER BY n_ratings DESC;

-- name: user_activity_buckets
SELECT CASE
         WHEN n_ratings < 10  THEN '05-09'
         WHEN n_ratings < 20  THEN '10-19'
         WHEN n_ratings < 50  THEN '20-49'
         WHEN n_ratings < 100 THEN '50-99'
         ELSE '100+'
       END AS bucket,
       COUNT(*)                      AS n_users,
       SUM(n_ratings)                AS n_ratings,
       ROUND(AVG(avg_rating), 3)     AS mean_user_avg
FROM users
GROUP BY bucket
ORDER BY bucket;

-- name: yearly_trend
SELECT CAST(strftime('%Y', ts / 1000, 'unixepoch') AS INTEGER) AS year,
       COUNT(*)                AS n_ratings,
       ROUND(AVG(rating), 3)   AS avg_rating,
       COUNT(DISTINCT user_idx) AS active_users
FROM ratings
GROUP BY year
ORDER BY year;

-- name: price_band_rating
SELECT CASE
         WHEN i.price IS NULL THEN '0 unknown'
         WHEN i.price < 20    THEN '1 <$20'
         WHEN i.price < 50    THEN '2 $20-49'
         WHEN i.price < 100   THEN '3 $50-99'
         ELSE '4 $100+'
       END AS price_band,
       COUNT(*)              AS n_ratings,
       ROUND(AVG(r.rating),3) AS avg_rating
FROM ratings r
JOIN items i ON i.item_idx = r.item_idx
GROUP BY price_band
ORDER BY price_band;

-- name: long_tail
-- Share of all ratings captured by the most popular 1%, 5%, 10%, 20% of items
-- (window functions: rank items by popularity, then running total).
WITH item_counts AS (
    SELECT item_idx, COUNT(*) AS n FROM ratings GROUP BY item_idx
), ranked AS (
    SELECT n,
           ROW_NUMBER() OVER (ORDER BY n DESC)            AS rk,
           SUM(n)       OVER (ORDER BY n DESC
                              ROWS UNBOUNDED PRECEDING)   AS cum_n,
           COUNT(*)     OVER ()                           AS n_items,
           SUM(n)       OVER ()                           AS total
    FROM item_counts
)
SELECT ROUND(100.0 * rk / n_items, 0) AS top_pct_items,
       ROUND(100.0 * cum_n / total, 1) AS pct_of_ratings
FROM ranked
WHERE rk IN (CAST(n_items * 0.01 AS INTEGER), CAST(n_items * 0.05 AS INTEGER),
             CAST(n_items * 0.10 AS INTEGER), CAST(n_items * 0.20 AS INTEGER),
             CAST(n_items * 0.50 AS INTEGER));

-- name: hidden_gems
-- Well-rated items that few people found: candidates a recommender should surface.
SELECT i.title, i.platform,
       COUNT(*)               AS n_ratings,
       ROUND(AVG(r.rating),2) AS avg_rating
FROM ratings r
JOIN items i ON i.item_idx = r.item_idx
WHERE i.item_type = 'Game'
GROUP BY r.item_idx
HAVING COUNT(*) BETWEEN 5 AND 15 AND AVG(r.rating) >= 4.8
ORDER BY avg_rating DESC, n_ratings DESC
LIMIT 15;
