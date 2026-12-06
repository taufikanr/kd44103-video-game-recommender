#!/usr/bin/env bash
# AI-assisted (Claude Code, Anthropic), 2026-12-06
# Download the raw Amazon Reviews 2023 "Video Games" files (about 3.1 GB).
set -euo pipefail
cd "$(dirname "$0")/../data/raw"
BASE="https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/raw"
fetch() {  # fetch <url> <file> <expected bytes>
  if [[ -f "$2" && $(wc -c < "$2" | tr -d ' ') == "$3" ]]; then echo "ok   $2 (already downloaded)"; return; fi
  echo "get  $2"
  curl -fL --retry 3 -C - -o "$2" "$1"
  [[ $(wc -c < "$2" | tr -d ' ') == "$3" ]] || { echo "size mismatch for $2" >&2; exit 1; }
}
fetch "$BASE/review_categories/Video_Games.jsonl"    Video_Games.jsonl      2682948518
fetch "$BASE/meta_categories/meta_Video_Games.jsonl" meta_Video_Games.jsonl 437375785
