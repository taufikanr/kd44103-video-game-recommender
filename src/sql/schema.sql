-- AI-assisted (Claude Code, Anthropic), 2026-12-06
-- Relational store (SQLite) for the cleaned, structured part of the pipeline.
-- Star schema: one fact table (ratings) and two dimensions (users, items).

PRAGMA foreign_keys = ON;

DROP TABLE IF EXISTS ratings;
DROP TABLE IF EXISTS users;
DROP TABLE IF EXISTS items;
DROP TABLE IF EXISTS review_text_sample;
DROP TABLE IF EXISTS monthly_volume;
DROP TABLE IF EXISTS platform_summary_full;

-- Dimension: every product in the catalogue (from the JSON metadata file).
CREATE TABLE items (
    item_idx        INTEGER PRIMARY KEY,      -- dense id used by ALS (NULL-free for 5-core items)
    parent_asin     TEXT    NOT NULL UNIQUE,
    title           TEXT,
    main_category   TEXT,
    store           TEXT,
    price           REAL CHECK (price IS NULL OR price >= 0),
    average_rating  REAL,
    rating_number   INTEGER,
    platform        TEXT,
    item_type       TEXT,
    category_path   TEXT,
    esrb_rating     TEXT,
    release_date    TEXT,
    in_5core        INTEGER NOT NULL DEFAULT 0
);

-- Dimension: users who survive the 5-core filter.
CREATE TABLE users (
    user_idx        INTEGER PRIMARY KEY,
    user_id         TEXT    NOT NULL UNIQUE,
    n_ratings       INTEGER NOT NULL,
    avg_rating      REAL,
    first_ts        INTEGER,
    last_ts         INTEGER
);

-- Fact: explicit ratings in the 5-core set (input to collaborative filtering).
CREATE TABLE ratings (
    user_idx        INTEGER NOT NULL REFERENCES users(user_idx),
    item_idx        INTEGER NOT NULL REFERENCES items(item_idx),
    rating          REAL    NOT NULL CHECK (rating BETWEEN 1 AND 5),
    ts              INTEGER NOT NULL,          -- unix epoch milliseconds
    PRIMARY KEY (user_idx, item_idx)
);

-- Unstructured text kept for text mining (stratified sample, 20k per star).
CREATE TABLE review_text_sample (
    review_id         INTEGER PRIMARY KEY,
    parent_asin       TEXT,
    rating            REAL,
    title             TEXT,
    text              TEXT,
    helpful_vote      INTEGER,
    verified_purchase INTEGER,
    year              INTEGER
);

-- Aggregates computed by Spark over all 4.55M cleaned reviews.
CREATE TABLE monthly_volume (
    month         TEXT PRIMARY KEY,
    n_reviews     INTEGER,
    avg_rating    REAL,
    pct_verified  REAL
);

CREATE TABLE platform_summary_full (
    platform      TEXT,
    item_type     TEXT,
    n_reviews     INTEGER,
    n_items       INTEGER,
    avg_rating    REAL,
    PRIMARY KEY (platform, item_type)
);

CREATE INDEX idx_ratings_item ON ratings(item_idx);
CREATE INDEX idx_ratings_ts   ON ratings(ts);
CREATE INDEX idx_items_plat   ON items(platform, item_type);
