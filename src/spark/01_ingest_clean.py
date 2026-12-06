# AI-assisted (Claude Code, Anthropic), 2026-12-06
"""
Step 1: ingest raw JSON Lines with Spark, clean them, build the 5-core
rating set, and write Parquet files for the later steps.

Inputs  (semi-structured): data/raw/Video_Games.jsonl        4.6M reviews
                            data/raw/meta_Video_Games.jsonl   137K items
Outputs (columnar):         data/processed/*.parquet
                            outputs/tables/ingest_stats.json
"""
import json
import sys
import time

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common import (K_CORE, META_CLEAN, MONTHLY, RATINGS_KCORE, RAW_META,
                    RAW_REVIEWS, REVIEW_SAMPLE, REVIEWS_CLEAN, SEED, TABLES,
                    get_spark, require)

# Explicit schemas. Schema inference fails on the metadata file because the
# free-form "details" object has keys that differ only by letter case
# ("Assembly Required" vs "assembly required"), so we read "details" as a
# raw JSON string and pull fields out with get_json_object().
REVIEW_SCHEMA = T.StructType([
    T.StructField("rating", T.DoubleType()),
    T.StructField("title", T.StringType()),
    T.StructField("text", T.StringType()),
    T.StructField("asin", T.StringType()),
    T.StructField("parent_asin", T.StringType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("timestamp", T.LongType()),
    T.StructField("helpful_vote", T.LongType()),
    T.StructField("verified_purchase", T.BooleanType()),
    T.StructField("_corrupt_record", T.StringType()),
])

META_SCHEMA = T.StructType([
    T.StructField("main_category", T.StringType()),
    T.StructField("title", T.StringType()),
    T.StructField("average_rating", T.DoubleType()),
    T.StructField("rating_number", T.LongType()),
    T.StructField("features", T.ArrayType(T.StringType())),
    T.StructField("description", T.ArrayType(T.StringType())),
    T.StructField("price", T.StringType()),
    T.StructField("store", T.StringType()),
    T.StructField("categories", T.ArrayType(T.StringType())),
    T.StructField("details", T.StringType()),
    T.StructField("parent_asin", T.StringType()),
    T.StructField("_corrupt_record", T.StringType()),
])


def log(msg):
    print(f"[ingest] {msg}", flush=True)


def clean_reviews(spark, stats):
    raw = (spark.read.schema(REVIEW_SCHEMA)
           .option("mode", "PERMISSIVE")
           .option("columnNameOfCorruptRecord", "_corrupt_record")
           .json(str(RAW_REVIEWS))
           .cache())
    stats["raw_reviews"] = raw.count()
    stats["corrupt_review_lines"] = raw.filter(F.col("_corrupt_record").isNotNull()).count()
    log(f"raw reviews: {stats['raw_reviews']:,} (corrupt lines: {stats['corrupt_review_lines']})")

    valid = raw.filter(
        F.col("_corrupt_record").isNull()
        & F.col("user_id").isNotNull()
        & F.col("parent_asin").isNotNull()
        & F.col("rating").between(1, 5)
        & F.col("timestamp").isNotNull()
    ).drop("_corrupt_record")
    stats["valid_reviews"] = valid.count()

    # A user can review the same product more than once (e.g. two editions
    # that share one parent_asin). Keep only the latest review per pair.
    w = Window.partitionBy("user_id", "parent_asin").orderBy(F.desc("timestamp"))
    dedup = (valid.withColumn("rn", F.row_number().over(w))
             .filter("rn = 1").drop("rn"))

    reviews = (dedup
               .withColumn("ts", (F.col("timestamp") / 1000).cast("timestamp"))
               .withColumn("year", F.year("ts"))
               .withColumn("text", F.coalesce(F.col("text"), F.lit("")))
               .withColumn("text_len", F.length("text"))
               .withColumn("helpful_vote", F.coalesce("helpful_vote", F.lit(0)))
               .select("user_id", "parent_asin", "rating", "title", "text",
                       "text_len", "helpful_vote", "verified_purchase",
                       "timestamp", "ts", "year"))
    reviews.write.mode("overwrite").partitionBy("year").parquet(str(REVIEWS_CLEAN))
    raw.unpersist()

    reviews = spark.read.parquet(str(REVIEWS_CLEAN))
    stats["dedup_reviews"] = reviews.count()
    stats["duplicates_removed"] = stats["valid_reviews"] - stats["dedup_reviews"]
    stats["raw_users"] = reviews.select("user_id").distinct().count()
    stats["raw_items"] = reviews.select("parent_asin").distinct().count()
    n_cells = stats["raw_users"] * stats["raw_items"]
    stats["raw_density_pct"] = 100.0 * stats["dedup_reviews"] / n_cells
    log(f"clean reviews: {stats['dedup_reviews']:,}  users: {stats['raw_users']:,}  "
        f"items: {stats['raw_items']:,}  density: {stats['raw_density_pct']:.5f}%")
    return reviews


def clean_meta(spark, stats):
    meta = spark.read.schema(META_SCHEMA).json(str(RAW_META))
    stats["raw_items_meta"] = meta.count()

    cat_path = F.concat_ws(" > ", "categories")
    platform = (F.when(cat_path.rlike("Nintendo|Switch|Wii|Game Boy|3DS"), "Nintendo")
                .when(cat_path.rlike("PlayStation|PS Vita|PSP"), "PlayStation")
                .when(cat_path.rlike("Xbox"), "Xbox")
                .when(cat_path.rlike("PC|Mac|Online Game Services"), "PC / Mac")
                .when(cat_path.rlike("Sega|Atari|Commodore|NEC|Neo Geo"), "Retro (Sega/Atari/other)")
                .when(F.size("categories") == 0, "Unknown")
                .otherwise("Other"))
    item_type = (F.when(F.array_contains("categories", "Games"), "Game")
                 .when(F.array_contains("categories", "Accessories"), "Accessory")
                 .when(cat_path.rlike("Consoles|Systems$|Microconsoles|Standalone Hardware"), "Console / Hardware")
                 .when(cat_path.rlike("Downloadable Content|Digital Content|Online Game Services"), "Digital")
                 .when(F.size("categories") == 0, "Unknown")
                 .otherwise("Other"))

    items = (meta.filter(F.col("parent_asin").isNotNull())
             .dropDuplicates(["parent_asin"])
             .withColumn("price", F.col("price").try_cast("double"))
             .withColumn("platform", platform)
             .withColumn("item_type", item_type)
             .withColumn("category_path", cat_path)
             .withColumn("esrb_rating", F.get_json_object("details", "$.Rated"))
             .withColumn("release_date", F.coalesce(
                 F.get_json_object("details", "$['Release date']"),
                 F.get_json_object("details", "$['Date First Available']")))
             .withColumn("item_text", F.lower(F.concat_ws(
                 " ", F.col("title"), F.concat_ws(" ", "features"),
                 F.concat_ws(" ", "description"))))
             .select("parent_asin", "title", "main_category", "store", "price",
                     "average_rating", "rating_number", "platform", "item_type",
                     "category_path", "esrb_rating", "release_date", "item_text"))
    items.write.mode("overwrite").parquet(str(META_CLEAN))
    stats["clean_items_meta"] = spark.read.parquet(str(META_CLEAN)).count()
    log(f"items with metadata: {stats['clean_items_meta']:,}")


def k_core(reviews, k, stats):
    """Iteratively drop users and items with fewer than k ratings until stable.
    Each round is a MapReduce-style count: map (key, 1) -> reduce by key."""
    df = reviews.select("user_id", "parent_asin", "rating", "timestamp")
    prev = -1
    rounds = 0
    while True:
        rounds += 1
        good_u = df.groupBy("user_id").count().filter(F.col("count") >= k).select("user_id")
        good_i = df.groupBy("parent_asin").count().filter(F.col("count") >= k).select("parent_asin")
        df = df.join(good_u, "user_id").join(good_i, "parent_asin").localCheckpoint()
        n = df.count()
        log(f"k-core round {rounds}: {n:,} ratings")
        if n == prev:
            break
        prev = n
    stats["kcore_rounds"] = rounds
    return df


def main():
    require(RAW_REVIEWS, "Run scripts/download_data.sh first.")
    require(RAW_META, "Run scripts/download_data.sh first.")
    TABLES.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    spark = get_spark("01_ingest_clean")
    stats = {}

    reviews = clean_reviews(spark, stats)
    clean_meta(spark, stats)

    # Monthly volume over the full cleaned data (feeds the time-series plot).
    (reviews.groupBy(F.date_trunc("month", "ts").alias("month"))
     .agg(F.count("*").alias("n_reviews"), F.avg("rating").alias("avg_rating"),
          F.avg(F.col("verified_purchase").cast("int")).alias("pct_verified"))
     .orderBy("month")
     .write.mode("overwrite").parquet(str(MONTHLY)))

    # 5-core rating set for collaborative filtering.
    kc = k_core(reviews, K_CORE, stats)
    kc.write.mode("overwrite").parquet(str(RATINGS_KCORE))
    kc = spark.read.parquet(str(RATINGS_KCORE))
    stats["kcore_ratings"] = kc.count()
    stats["kcore_users"] = kc.select("user_id").distinct().count()
    stats["kcore_items"] = kc.select("parent_asin").distinct().count()
    stats["kcore_density_pct"] = 100.0 * stats["kcore_ratings"] / (stats["kcore_users"] * stats["kcore_items"])
    log(f"5-core: {stats['kcore_ratings']:,} ratings, {stats['kcore_users']:,} users, "
        f"{stats['kcore_items']:,} items, density {stats['kcore_density_pct']:.4f}%")

    # Unstructured text sample for R text mining: stratified by star rating so
    # every rating level has enough reviews (20,000 per star, non-empty text).
    per_star = 20000
    counts = {int(r["rating"]): r["count"] for r in
              reviews.filter("text_len > 20").groupBy("rating").count().collect()}
    fractions = {float(s): min(1.0, per_star * 1.1 / c) for s, c in counts.items()}
    sample = (reviews.filter("text_len > 20")
              .sampleBy("rating", fractions, seed=SEED)
              .withColumn("rn", F.row_number().over(
                  Window.partitionBy("rating").orderBy(F.rand(SEED))))
              .filter(F.col("rn") <= per_star).drop("rn")
              .select("user_id", "parent_asin", "rating", "title", "text",
                      "helpful_vote", "verified_purchase", "year"))
    sample.coalesce(1).write.mode("overwrite").parquet(str(REVIEW_SAMPLE))
    stats["text_sample_rows"] = spark.read.parquet(str(REVIEW_SAMPLE)).count()

    stats["runtime_sec"] = round(time.time() - t0, 1)
    (TABLES / "ingest_stats.json").write_text(json.dumps(stats, indent=2))
    log(f"done in {stats['runtime_sec']} s -> outputs/tables/ingest_stats.json")
    spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # keep the error readable for the README user
        print(f"[ingest] FAILED: {type(exc).__name__}: {str(exc)[:500]}", file=sys.stderr)
        sys.exit(1)
