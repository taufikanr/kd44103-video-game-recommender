#!/usr/bin/env bash
# AI-assisted (Claude Code, Anthropic), 2026-12-06
# Run the whole pipeline end to end:  ./run_pipeline.sh
# Skip steps with e.g.  FROM=4 ./run_pipeline.sh   (start at step 4)
set -euo pipefail
cd "$(dirname "$0")"
FROM=${FROM:-0}
PY=.venv/bin/python
export LANG=en_US.UTF-8 LC_ALL=en_US.UTF-8
export PYSPARK_PYTHON="$PWD/$PY" PYSPARK_DRIVER_PYTHON="$PWD/$PY"
step() { local n=$1; shift; if (( n >= FROM )); then echo; echo "=== step $n: $1 ==="; shift; "$@"; fi; }

[[ -x $PY ]] || { echo "No .venv found. See README: python3 -m venv .venv && .venv/bin/pip install -r requirements.txt"; exit 1; }
command -v Rscript >/dev/null || { echo "Rscript not found. Install R >= 4.3."; exit 1; }
mkdir -p outputs/logs

step 0 "download raw JSONL (3.1 GB, skipped if present)" bash scripts/download_data.sh
step 1 "Spark: ingest + clean + 5-core"   bash -c "$PY src/spark/01_ingest_clean.py   2> outputs/logs/01.err"
step 2 "Spark -> SQLite store"            bash -c "$PY src/spark/02_build_store.py    2> outputs/logs/02.err"
step 3 "R: SQL queries + EDA figures"     Rscript src/r/01_sql_eda.R
step 4 "R: text mining (tidytext)"        Rscript src/r/02_text_sentiment.R
step 5 "Spark MLlib: train + evaluate"    bash -c "$PY src/spark/03_train_evaluate.py 2> outputs/logs/03.err"
step 6 "R: model figures"                 Rscript src/r/03_model_plots.R
step 7 "R Markdown dashboard"             Rscript -e "rmarkdown::render('dashboard/dashboard.Rmd', output_dir = 'dashboard', quiet = TRUE)"
echo; echo "Done. Open dashboard/dashboard.html"
