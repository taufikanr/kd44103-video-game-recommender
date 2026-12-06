# AI-assisted (Claude Code, Anthropic), 2026-12-06
"""Shared paths and the SparkSession builder used by every Spark step."""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data" / "raw"
PROC = ROOT / "data" / "processed"
TABLES = ROOT / "outputs" / "tables"

RAW_REVIEWS = RAW / "Video_Games.jsonl"
RAW_META = RAW / "meta_Video_Games.jsonl"

REVIEWS_CLEAN = PROC / "reviews_clean.parquet"
META_CLEAN = PROC / "items_clean.parquet"
RATINGS_KCORE = PROC / "ratings_5core.parquet"
REVIEW_SAMPLE = PROC / "review_text_sample.parquet"
MONTHLY = PROC / "monthly_volume.parquet"
SQLITE_DB = PROC / "recsys.db"

K_CORE = 5          # every user and item keeps at least 5 ratings
SEED = 42


def get_spark(app_name: str, memory: str = "8g"):
    """Local Spark session. Workers must use the same Python as the driver."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", memory)
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.setCheckpointDir(str(PROC / "_checkpoints"))
    return spark


def require(path: Path, hint: str):
    """Fail early with a readable message instead of a Java stack trace."""
    if not path.exists():
        sys.exit(f"[error] missing {path.relative_to(ROOT)}. {hint}")
