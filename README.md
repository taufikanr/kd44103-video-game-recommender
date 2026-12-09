# Video Game Recommender: an end-to-end big data pipeline

KD44103 Big Data Analytics, Group Assignment, **Topic C: E-Commerce Recommendation System**
Repository: <https://github.com/taufikanr/kd44103-video-game-recommender>
Group: Group 3 · Members: Muhammad Taufik bin Anuar, Abdullah Azam bin Ishak, Muhammad Irfan Shah bin Muhammad Maran, Tanusha a/p Suresh

We build a product recommender for Amazon's Video Games category from 4.6 million raw reviews. Spark ingests the semi-structured JSON, cleans it and builds a 5-core rating matrix; SQLite stores the structured result; R does SQL analysis, EDA and text mining of the review text; Spark MLlib trains ALS (explicit and implicit), a TF-IDF content model and a hybrid, and compares them with ranking metrics against popularity and random baselines.

## Pipeline

```
 data/raw/*.jsonl  (semi-structured, 3.1 GB)
        │  Spark: explicit schema, de-duplication, 5-core filter (MapReduce-style counts)
        ▼
 data/processed/*.parquet  (columnar)  ─────────────┐
        │  Spark → pandas → SQLite                    │  Spark MLlib
        ▼                                             ▼
 data/processed/recsys.db  (structured, star schema)  ALS explicit / ALS implicit /
        │  R: DBI + SQL queries, ggplot2               TF-IDF content / hybrid
        │  R: tidytext on review text (unstructured)   + popularity & random baselines
        ▼                                             ▼
 outputs/figures/*.png, outputs/tables/*.csv  ──►  dashboard/dashboard.html
```

| Step | Script | Tool | What it does |
|---|---|---|---|
| 0 | `scripts/download_data.sh` | curl | Downloads the two raw JSONL files (checks byte size, resumes) |
| 1 | `src/spark/01_ingest_clean.py` | PySpark | Reads 4.6M reviews + 137k items with explicit schemas, removes corrupt rows and duplicates, derives platform / item type from the category path, iterative 5-core filter, stratified text sample |
| 2 | `src/spark/02_build_store.py` | PySpark, SQLite | Dense integer ids, loads the star schema in `src/sql/schema.sql`, checks foreign keys |
| 3 | `src/r/01_sql_eda.R` | R, SQL, ggplot2 | Runs every query in `src/sql/analysis_queries.sql`, figures 1-6 |
| 4 | `src/r/02_text_sentiment.R` | R, tidytext | Bing lexicon sentiment with negation handling, TF-IDF by star level, figures 7-8 |
| 5 | `src/spark/03_train_evaluate.py` | Spark MLlib, NumPy | Temporal split, ALS grid search on validation, content and hybrid models, test metrics, cross-check with Spark `RankingEvaluator` |
| 6 | `src/r/03_model_plots.R` | R, ggplot2 | Figures 9-14 |
| 7 | `dashboard/dashboard.Rmd` | R Markdown | Self-contained HTML dashboard |

## How to run

Requirements: Python 3.10-3.13, Java 17 or newer, R ≥ 4.3, about 8 GB free RAM and 6 GB disk.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
Rscript -e 'install.packages(c("DBI","RSQLite","dplyr","tidyr","ggplot2","scales","patchwork","tidytext","stringr","jsonlite","rmarkdown","knitr"))'
./run_pipeline.sh            # everything, about 15 minutes on a 10-core laptop
FROM=3 ./run_pipeline.sh     # re-run from step 3 onwards (data already processed)
```

Each step checks that its inputs exist and stops with a readable message if they don't. Spark's Java logs go to `outputs/logs/`.

Note for macOS with Anaconda on the PATH: if `RSQLite` fails to load with a `libcurl` error, reinstall it with a clean path: `PATH=/opt/homebrew/bin:/usr/bin:/bin Rscript -e 'install.packages("RSQLite")'`.

## Data

Amazon Reviews 2023, Video Games category (Hou et al., 2024, McAuley Lab, UC San Diego), <https://amazon-reviews-2023.github.io/>.

| File | Type | Size | Records |
|---|---|---|---|
| `Video_Games.jsonl` | semi-structured (JSON Lines) + unstructured text | 2.7 GB | 4,624,615 reviews |
| `meta_Video_Games.jsonl` | semi-structured, nested arrays and free-form objects | 0.44 GB | 137,269 products |

After cleaning: 4,555,500 reviews; 5-core set: 814,586 ratings, 94,762 users, 25,612 items (matches the authors' published 5-core benchmark).

## Results

See `dashboard/dashboard.html` for every figure and table. Main test-set results (10,000 random test users, items already rated excluded):

| Model | Precision@10 | Recall@10 | NDCG@10 | HitRate@10 | Coverage@10 |
|---|---|---|---|---|---|
| Hybrid | 0.0118 | 0.0802 | 0.0475 | 0.110 | 0.136 |
| ALS implicit | 0.0115 | 0.0785 | 0.0468 | 0.107 | 0.128 |
| Popularity | 0.0041 | 0.0247 | 0.0144 | 0.040 | 0.001 |
| Content TF-IDF | 0.0026 | 0.0174 | 0.0097 | 0.025 | 0.592 |
| ALS explicit | 0.0002 | 0.0012 | 0.0006 | 0.002 | 0.112 |
| Random | 0.0001 | 0.0003 | 0.0001 | 0.001 | 0.979 |

- Best: **Hybrid** (90% implicit ALS + 10% content), NDCG@10 0.0475, 3.3× the popularity baseline. Its gain over implicit ALS alone is small (+1.5%); coverage rises from 12.8% to 13.6%.
- Implicit ALS (rank 128, α 10, λ 0.1) on all 94,762 test users: NDCG@10 0.0466, close to the 10k-user sample.
- Explicit ALS is tuned for RMSE (1.213) but ranks badly and does not beat the user-mean baseline (1.164).
- Metric code cross-checked with Spark's `RankingEvaluator`: identical precision@10, recall@10 and NDCG@10.
- An item's 10 nearest neighbours in implicit-ALS factor space share its platform 64% of the time (chance 23%), although platform was never a model input.
- Text: Spearman ρ = 0.59 between review sentiment and stars.

## Repository layout

```
run_pipeline.sh          one command for the whole pipeline
scripts/                 data download
src/spark/               PySpark steps (ingest, store, models) + common.py
src/sql/                 schema.sql, analysis_queries.sql
src/r/                   theme.R, EDA, text mining, model figures
outputs/figures/         14 PNG figures (300 dpi)
outputs/tables/          CSV / JSON results used by the dashboard and report
dashboard/               dashboard.Rmd and the knitted dashboard.html
slides/                  presentation deck
```

## AI usage

Code in this repository was written with AI assistance (Claude Code, Anthropic) and is labelled with `# AI-assisted (Claude Code, Anthropic), 2026-12-06` at the top of each file, as required by the assignment brief. Every team member has read and run the code and can explain it.
