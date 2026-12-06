# AI-assisted (Claude Code, Anthropic), 2026-12-06
"""
Step 2: give users and items dense integer ids (needed by ALS), write the
indexed rating set back to Parquet, and load the structured tables into the
SQLite store defined in src/sql/schema.sql.
"""
import sqlite3
import sys
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import (META_CLEAN, MONTHLY, PROC, RATINGS_KCORE, REVIEW_SAMPLE,
                    REVIEWS_CLEAN, ROOT, SQLITE_DB, get_spark, require)

RATINGS_INDEXED = PROC / "ratings_indexed.parquet"
SCHEMA = ROOT / "src" / "sql" / "schema.sql"


def log(msg):
    print(f"[store] {msg}", flush=True)


def to_sqlite(df, table, con, chunk=50_000):
    """Stream a Spark DataFrame into an existing SQLite table in chunks."""
    pdf = df.toPandas()
    pdf.to_sql(table, con, if_exists="append", index=False, chunksize=chunk)
    log(f"  {table}: {len(pdf):,} rows")


def main():
    for p in (RATINGS_KCORE, META_CLEAN, REVIEW_SAMPLE, MONTHLY, REVIEWS_CLEAN):
        require(p, "Run src/spark/01_ingest_clean.py first.")
    t0 = time.time()
    spark = get_spark("02_build_store")

    kc = spark.read.parquet(str(RATINGS_KCORE))
    meta = spark.read.parquet(str(META_CLEAN))

    # Dense ids. 5-core items take 0..n-1 so ALS factor matrices stay compact;
    # the rest of the catalogue continues after them.
    users = (kc.groupBy("user_id")
             .agg(F.count("*").alias("n_ratings"), F.avg("rating").alias("avg_rating"),
                  F.min("timestamp").alias("first_ts"), F.max("timestamp").alias("last_ts"))
             .withColumn("user_idx", F.row_number().over(Window.orderBy("user_id")) - 1))
    core_items = kc.select("parent_asin").distinct().withColumn("in_5core", F.lit(1))
    all_asins = (meta.select("parent_asin")
                 .unionByName(kc.select("parent_asin")).distinct()
                 .join(core_items, "parent_asin", "left")
                 .fillna(0, ["in_5core"]))
    items_idx = all_asins.withColumn(
        "item_idx",
        F.row_number().over(Window.orderBy(F.desc("in_5core"), "parent_asin")) - 1)
    items = items_idx.join(meta.drop("item_text"), "parent_asin", "left")

    ratings = (kc.join(users.select("user_id", "user_idx"), "user_id")
               .join(items_idx.select("parent_asin", "item_idx"), "parent_asin")
               .select("user_idx", "item_idx", "rating", F.col("timestamp").alias("ts")))
    ratings.write.mode("overwrite").parquet(str(RATINGS_INDEXED))
    ratings = spark.read.parquet(str(RATINGS_INDEXED))

    # Full-data aggregate by platform and item type (Spark join over 4.55M rows).
    reviews = spark.read.parquet(str(REVIEWS_CLEAN))
    plat = (reviews.join(meta.select("parent_asin", "platform", "item_type"), "parent_asin", "left")
            .fillna("Unknown", ["platform", "item_type"])
            .groupBy("platform", "item_type")
            .agg(F.count("*").alias("n_reviews"),
                 F.countDistinct("parent_asin").alias("n_items"),
                 F.avg("rating").alias("avg_rating")))

    monthly = (spark.read.parquet(str(MONTHLY))
               .withColumn("month", F.date_format("month", "yyyy-MM")))
    text = (spark.read.parquet(str(REVIEW_SAMPLE))
            .withColumn("review_id", F.monotonically_increasing_id())
            .withColumn("verified_purchase", F.col("verified_purchase").cast("int"))
            .select("review_id", "parent_asin", "rating", "title", "text",
                    "helpful_vote", "verified_purchase", "year"))

    log(f"writing SQLite store -> {SQLITE_DB.relative_to(ROOT)}")
    if SQLITE_DB.exists():
        SQLITE_DB.unlink()
    con = sqlite3.connect(SQLITE_DB)
    try:
        con.executescript(SCHEMA.read_text())
        to_sqlite(items.select("item_idx", "parent_asin", "title", "main_category", "store",
                               "price", "average_rating", "rating_number", "platform",
                               "item_type", "category_path", "esrb_rating",
                               "release_date", "in_5core"), "items", con)
        to_sqlite(users.select("user_idx", "user_id", "n_ratings", "avg_rating",
                               "first_ts", "last_ts"), "users", con)
        to_sqlite(ratings, "ratings", con)
        to_sqlite(text, "review_text_sample", con)
        to_sqlite(monthly, "monthly_volume", con)
        to_sqlite(plat, "platform_summary_full", con)
        con.commit()
        bad = con.execute("PRAGMA foreign_key_check").fetchall()
        if bad:
            raise RuntimeError(f"{len(bad)} foreign-key violations in SQLite store")
        con.execute("ANALYZE")
    finally:
        con.close()

    size_mb = SQLITE_DB.stat().st_size / 1e6
    log(f"done in {time.time() - t0:.1f} s, recsys.db = {size_mb:.0f} MB")
    spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"[store] FAILED: {type(exc).__name__}: {str(exc)[:500]}", file=sys.stderr)
        sys.exit(1)
