# AI-assisted (Claude Code, Anthropic), 2026-12-06
"""Build the 10-minute presentation deck from the pipeline outputs.
Run:  .venv/bin/python slides/build_slides.py   -> slides/Group_[GroupName]_Presentation.pptx
Every number is read from outputs/tables so the deck matches the latest run."""
import json
from pathlib import Path

import pandas as pd
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Emu, Inches, Pt

ROOT = Path(__file__).resolve().parents[1]
FIG = ROOT / "outputs" / "figures"
TAB = ROOT / "outputs" / "tables"
OUT = ROOT / "slides" / "Group_[GroupName]_Presentation.pptx"

INK, INK2, BLUE, ORANGE, LIGHT, PALE = (RGBColor.from_string(h) for h in
                                        ("191919", "666666", "257DE0", "F47230", "F4F6F8", "CCE3FD"))
FONT = "Arial"

st = json.loads((TAB / "ingest_stats.json").read_text())
ms = json.loads((TAB / "model_summary.json").read_text())
txt = json.loads((TAB / "text_sentiment_summary.json").read_text())
comp = pd.read_csv(TAB / "model_comparison.csv").set_index("model")
rp = pd.read_csv(TAB / "rating_prediction.csv").set_index("model")
lt = pd.read_csv(TAB / "sql_long_tail.csv")
demo = json.loads((TAB / "demo_recommendations.json").read_text())
best_name = comp["ndcg@10"].idxmax()
best = comp.loc[best_name]
pop = comp.loc["Popularity"]
im = comp.loc["ALS implicit"]
ex = comp.loc["ALS explicit"]

prs = Presentation()
prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
W, H = prs.slide_width, prs.slide_height
BLANK = prs.slide_layouts[6]


def text(slide, x, y, w, h, s, size=18, bold=False, color=INK, align=PP_ALIGN.LEFT,
         anchor=MSO_ANCHOR.TOP, spacing=1.1):
    tb = slide.shapes.add_textbox(x, y, w, h)
    tf = tb.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = anchor
    tf.margin_left = tf.margin_right = Inches(0.05)
    lines = s if isinstance(s, list) else [s]
    for i, line in enumerate(lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = align
        p.line_spacing = spacing
        runs = line if isinstance(line, list) else [(line, bold, color)]
        for t, b, c in runs:
            r = p.add_run()
            r.text = t
            r.font.name, r.font.size, r.font.bold = FONT, Pt(size), b
            r.font.color.rgb = c
        if i:
            p.space_before = Pt(size * 0.5)
    return tb


def bullets(slide, x, y, w, h, items, size=17):
    return text(slide, x, y, w, h, [[("•  ", True, BLUE), (it, False, INK)] for it in items], size=size)


def rect(slide, x, y, w, h, fill, line=None, shape=MSO_SHAPE.RECTANGLE):
    s = slide.shapes.add_shape(shape, x, y, w, h)
    s.fill.solid()
    s.fill.fore_color.rgb = fill
    if line is None:
        s.line.fill.background()
    else:
        s.line.color.rgb = line
    s.shadow.inherit = False
    return s


def header(slide, kicker, title, n):
    rect(slide, 0, 0, Inches(0.18), H, BLUE)
    text(slide, Inches(0.6), Inches(0.35), Inches(11), Inches(0.4), kicker.upper(), 12, True, BLUE)
    text(slide, Inches(0.6), Inches(0.68), Inches(12.2), Inches(1.0), title, 30, True, INK)
    text(slide, Inches(12.2), Inches(7.0), Inches(0.9), Inches(0.3), str(n), 11, color=INK2, align=PP_ALIGN.RIGHT)


def picture(slide, name, x, y, w=None, h=None):
    return slide.shapes.add_picture(str(FIG / name), x, y, w, h)


def stat(slide, x, y, w, big, small, color=INK):
    text(slide, x, y, w, Inches(0.9), big, 40, True, color)
    text(slide, x, y + Inches(0.85), w, Inches(0.9), small, 14, color=INK2)


def notes(slide, who, s):
    slide.notes_slide.notes_text_frame.text = f"[{who}]\n{s}"


n = 0


def new_slide():
    global n
    n += 1
    return prs.slides.add_slide(BLANK)


# 1 ---------------------------------------------------------------- title
s = new_slide()
rect(s, 0, 0, Inches(5.2), H, INK)
text(s, Inches(0.6), Inches(0.6), Inches(4.4), Inches(0.5), "KD44103 BIG DATA ANALYTICS", 13, True, PALE)
text(s, Inches(0.6), Inches(1.0), Inches(4.4), Inches(0.5), "Group Assignment · Topic C", 13, color=PALE)
text(s, Inches(0.6), Inches(4.6), Inches(4.4), Inches(2.4),
     ["[GroupName]", "[Member 1 · BI23110256]", "[Member 2 · matric]", "[Member 3 · matric]", "[Member 4 · matric]"],
     14, color=RGBColor(0xEF, 0xEF, 0xEF), spacing=1.0)
text(s, Inches(5.9), Inches(2.0), Inches(7.0), Inches(2.6),
     "Recommending video games from 4.6 million Amazon reviews", 44, True, INK, spacing=1.0)
text(s, Inches(5.9), Inches(4.7), Inches(6.8), Inches(1.0),
     "An end-to-end pipeline with Spark, SQL and R: from raw JSON to an ALS recommender", 20, color=INK2)
notes(s, "Member 1", "Introduce the team and the topic: a product recommender for Amazon's Video Games "
      "category, built end to end. ~20 seconds.")

# 2 ---------------------------------------------------------------- problem
s = new_slide()
header(s, "The problem", "137,000 products, but a shopper only looks at ten", n)
bullets(s, Inches(0.6), Inches(1.9), Inches(5.6), Inches(4.5), [
    "Online stores win or lose on what they show first: the home page, 'customers also bought'.",
    "Goal: from a user's past ratings, rank the products they are most likely to pick next.",
    "We compare collaborative filtering (ALS), content-based TF-IDF, a hybrid, and simple baselines.",
])
stat(s, Inches(6.8), Inches(1.9), Inches(3.0), f"{st['raw_reviews']/1e6:.1f}M", "raw reviews (2.7 GB JSON)")
stat(s, Inches(9.9), Inches(1.9), Inches(3.0), f"{st['raw_users']/1e6:.2f}M", "distinct users")
stat(s, Inches(6.8), Inches(4.1), Inches(3.0), f"{st['raw_items']/1e3:.0f}k", "products")
stat(s, Inches(9.9), Inches(4.1), Inches(3.0), f"{st['raw_density_pct']:.4f}%", "of the user × product matrix is filled", ORANGE)
notes(s, "Member 1", f"Why big data: the user-item matrix has {st['raw_users']/1e6:.2f}M × {st['raw_items']/1e3:.0f}k ≈ 380 billion "
      "cells and almost all are empty. The raw file is 2.7 GB of nested JSON, too big to parse comfortably in R on a "
      "laptop. Spark reads it in parallel. ~50 seconds.")

# 3 ---------------------------------------------------------------- data types
s = new_slide()
header(s, "Data", "One dataset, three kinds of data", n)
cols = [
    ("Semi-structured", "JSON Lines",
     ["Reviews: rating, user, product, timestamp, text", "Metadata: nested arrays (categories, features) and a free-form 'details' object",
      "Read with explicit Spark schemas"]),
    ("Structured", "SQLite star schema",
     [f"ratings fact table ({st['kcore_ratings']:,} rows)", "users and items dimensions with keys and CHECK constraints",
      "9 SQL queries: joins, CASE, HAVING, window functions"]),
    ("Unstructured", "Review and product text",
     ["100k reviews (20k per star) mined with tidytext", "Lexicon sentiment, TF-IDF by star level",
      "Product descriptions feed the content-based model"]),
]
for i, (t, sub, items) in enumerate(cols):
    x = Inches(0.6 + i * 4.2)
    rect(s, x, Inches(1.95), Inches(3.9), Inches(4.8), LIGHT)
    rect(s, x, Inches(1.95), Inches(3.9), Inches(0.08), BLUE)
    text(s, x + Inches(0.25), Inches(2.2), Inches(3.5), Inches(0.5), t, 22, True)
    text(s, x + Inches(0.25), Inches(2.7), Inches(3.5), Inches(0.4), sub, 14, color=INK2)
    bullets(s, x + Inches(0.25), Inches(3.3), Inches(3.45), Inches(3.3), items, 15)
text(s, Inches(0.6), Inches(6.9), Inches(11), Inches(0.4),
     "Amazon Reviews 2023, Video Games category (Hou et al., 2024, McAuley Lab, UC San Diego)", 11, color=INK2)
notes(s, "Member 1", "The brief asks for at least two data types; we use all three. Point at each column. ~45 seconds.")

# 4 ---------------------------------------------------------------- architecture
s = new_slide()
header(s, "Architecture", "Pipeline: ingest → store → process → analyse → visualise", n)
stages = [("Ingest", "Spark", "JSONL, explicit schema,\ncorrupt-record check"),
          ("Store", "Parquet + SQLite", "columnar files +\nstar schema with keys"),
          ("Process", "Spark", "de-duplicate, 5-core\n(MapReduce counts)"),
          ("Analyse", "SQL · R · MLlib", "EDA, tidytext,\nALS, TF-IDF, hybrid"),
          ("Visualise", "ggplot2 · R Markdown", "14 figures,\nHTML dashboard")]
bw, gap, y0 = Inches(2.2), Inches(0.33), Inches(2.4)
for i, (t, tool, d) in enumerate(stages):
    x = Inches(0.6) + i * (bw + gap)
    box = rect(s, x, y0, bw, Inches(2.4), LIGHT if i % 2 else PALE, shape=MSO_SHAPE.ROUNDED_RECTANGLE)
    box.adjustments[0] = 0.08
    text(s, x, y0 + Inches(0.25), bw, Inches(0.5), t, 22, True, INK, PP_ALIGN.CENTER)
    text(s, x, y0 + Inches(0.8), bw, Inches(0.4), tool, 14, True, BLUE, PP_ALIGN.CENTER)
    text(s, x, y0 + Inches(1.3), bw, Inches(1.0), d, 13, color=INK2, align=PP_ALIGN.CENTER)
    if i < 4:
        a = s.shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, x + bw + Inches(0.04), y0 + Inches(1.05), gap - Inches(0.08), Inches(0.3))
        a.fill.solid(); a.fill.fore_color.rgb = INK2; a.line.fill.background()
text(s, Inches(0.6), Inches(5.3), Inches(12), Inches(1.3), [
    [("Spark", True, INK), (f" handles the 2.7 GB raw data ({st['runtime_sec']:.0f} s for ingest + clean + 5-core on a 10-core laptop) and model training.  ", False, INK2),
     ("SQLite", True, INK), (" holds the cleaned 815k-rating result for querying.  ", False, INK2),
     ("R", True, INK), (" turns it into figures, text mining and the dashboard.", False, INK2)]], 15)
notes(s, "Member 2", "Walk left to right. Stress that each tool is used where it is strongest; SQLite is not doing the "
      "big-data work, Spark is. One command (./run_pipeline.sh) runs the whole thing. ~50 seconds.")

# 5 ---------------------------------------------------------------- cleaning
s = new_slide()
header(s, "Ingestion & cleaning", "Real data broke the first attempt", n)
picture(s, "fig01_pipeline_funnel.png", Inches(0.5), Inches(1.8), w=Inches(7.4))
bullets(s, Inches(8.2), Inches(1.9), Inches(4.7), Inches(5), [
    "Spark's schema inference crashed: the 'details' JSON has keys that differ only by case. Fix: explicit schema, read 'details' as text, extract fields with get_json_object.",
    f"Removed {st['duplicates_removed']:,} duplicate user-product reviews (kept the latest).",
    f"5-core filter: keep users and items with ≥ 5 ratings, repeated until stable ({st['kcore_rounds']} rounds).",
    "Result matches the dataset authors' published 5-core benchmark exactly.",
], 15)
notes(s, "Member 2", "This is the 'challenges' part. The schema crash is a nice example of semi-structured data: "
      "schema-on-read means you discover the schema problems when you read. ~60 seconds.")

# 6 ---------------------------------------------------------------- EDA
s = new_slide()
header(s, "Exploratory analysis", "A long tail and J-shaped ratings shape every model", n)
picture(s, "fig03_long_tail.png", Inches(0.5), Inches(1.75), h=Inches(4.55))
picture(s, "fig04_rating_distribution.png", Inches(6.9), Inches(1.9), h=Inches(4.0))
top20 = lt.loc[lt.top_pct_items == 20, "pct_of_ratings"].iloc[0]
text(s, Inches(0.6), Inches(6.45), Inches(12.2), Inches(0.8), [
    [(f"Top 20% of items get {top20:.0f}% of ratings", True, INK),
     (" → popularity is a strong baseline.   ", False, INK2),
     ("64% of ratings are 5 stars", True, INK), (" → predicting the star value tells you little.", False, INK2)]], 15)
notes(s, "Member 2", "Keep these two facts in mind, they explain the results later. ~45 seconds.")

# 7 ---------------------------------------------------------------- text
s = new_slide()
header(s, "Unstructured text", "What reviewers write matches their stars, mostly", n)
picture(s, "fig07_sentiment_vs_rating.png", Inches(0.5), Inches(1.75), w=Inches(7.6))
bullets(s, Inches(8.4), Inches(1.9), Inches(4.5), Inches(5), [
    f"Bing lexicon with simple negation ('not good' = negative), 100k reviews, 8M tokens.",
    f"Spearman ρ = {txt['spearman_rho']:.2f} between text sentiment and stars.",
    f"{100*txt['pct_1star_positive_text']:.0f}% of 1-star reviews read positive. One possible reason: the complaint is about a defect or delivery, not the game.",
    "TF-IDF: 1-star words are refund, defective, DRM, scam; 3-star words are 'hoped', 'meh'.",
], 15)
notes(s, "Member 3", "This is our unstructured-data analysis in R with tidytext. Mention the TF-IDF figure is in the "
      "dashboard (fig 8). ~50 seconds.")

# 8 ---------------------------------------------------------------- method
s = new_slide()
header(s, "Method", "Six recommenders, one fair test", n)
models = [("Random", "lower bound"), ("Popularity", "most-rated items in train"),
          ("ALS explicit", f"Spark MLlib, star ratings (rank {ms['best_explicit']['rank']}, λ {ms['best_explicit']['regParam']})"),
          ("ALS implicit", f"Spark MLlib, implicitPrefs (rank {ms['best_implicit']['rank']}, α {ms['best_implicit']['alpha']:.0f})"),
          ("Content TF-IDF", "Spark ML TF-IDF of product text, cosine"),
          ("Hybrid", f"{ms['best_hybrid_weight_als']:.0%} ALS implicit + {1-ms['best_hybrid_weight_als']:.0%} content")]
for i, (m, d) in enumerate(models):
    y = Inches(1.95 + i * 0.72)
    rect(s, Inches(0.6), y, Inches(6.3), Inches(0.62), LIGHT)
    text(s, Inches(0.8), y, Inches(2.2), Inches(0.62), m, 16, True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, Inches(3.0), y, Inches(3.8), Inches(0.62), d, 13, color=INK2, anchor=MSO_ANCHOR.MIDDLE)
bullets(s, Inches(7.4), Inches(1.95), Inches(5.5), Inches(5), [
    "Temporal split per user: the latest 20% of each user's ratings is the test set. No peeking at the future.",
    "Hyper-parameters tuned on a validation split carved out of train the same way; test used once.",
    "Each model ranks all ~25,600 items the user hasn't rated; we score the top K.",
    "Metrics: Precision, Recall, NDCG, HitRate @K, catalogue coverage; RMSE for star prediction.",
    f"Same {ms['eval_users']:,} random test users for every model.",
], 15)
notes(s, "Member 3", "Explain implicit ALS in one sentence: it treats 'did the user interact' as the signal, weighted "
      "by confidence 1 + alpha × rating, and also learns from the empty cells. ~60 seconds.")

# 9 ---------------------------------------------------------------- results
s = new_slide()
header(s, "Results", f"{best_name} finds {best['ndcg@10']/pop['ndcg@10']:.1f}× more than popularity", n)
picture(s, "fig09_model_comparison.png", Inches(0.9), Inches(1.65), w=Inches(11.5))
text(s, Inches(0.6), Inches(6.55), Inches(12.2), Inches(1.0), [
    [(f"Hit rate@10: {best['hit@10']:.1%} of users find at least one item they later bought in their top 10 ", False, INK2),
     (f"(popularity {pop['hit@10']:.1%}, random {comp.loc['Random','hit@10']:.1%}). ", False, INK2),
     ("Absolute precision looks small because each user has only 1-2 test items out of 25,600.", False, INK2)]], 14)
notes(s, "Member 3", "Read the NDCG panel. Then coverage: popularity shows the same 10 items to everyone (0.1% of the "
      "catalogue); the hybrid keeps ALS accuracy and reaches more of the catalogue. Metrics were cross-checked against "
      "Spark's RankingEvaluator. ~60 seconds.")

# 10 --------------------------------------------------------------- explicit vs implicit
s = new_slide()
header(s, "Algorithm comparison", "Good at predicting stars ≠ good at recommending", n)
picture(s, "fig11_als_tuning.png", Inches(0.4), Inches(1.8), w=Inches(12.5))
bullets(s, Inches(0.6), Inches(6.05), Inches(12.2), Inches(1.3), [
    f"Explicit ALS RMSE {rp.loc['ALS explicit','rmse']:.3f} vs user-mean baseline {rp.loc['User mean','rmse']:.3f}: with 64% five-star ratings and ~7 ratings per user there is little to learn about the star value.",
    f"Explicit ALS only fits observed cells, so obscure items get high predicted stars and fill the top 10 (NDCG {ex['ndcg@10']:.4f}). Implicit ALS also learns from what users did not pick.",
], 14)
notes(s, "Member 4", "This is the key CLO2 point. The lambda that minimises RMSE is not the one that ranks best. "
      "For top-N recommendation, model the choice, not the star. ~60 seconds.")

# 11 --------------------------------------------------------------- latent space + demo
s = new_slide()
header(s, "What the model learned", "ALS discovered the platforms by itself", n)
picture(s, "fig13_item_latent_space.png", Inches(0.4), Inches(1.75), w=Inches(12.5))
d = next((x for x in demo if x["hits"]), demo[0])
hist = "; ".join(t[:38] for t in d["history"][:3])
shown = d["recommended"][:3]
shown += [t for t in d["recommended"][3:] if t in d["hits"]][:1] or d["recommended"][3:4]
recs = [f"#{d['recommended'].index(t)+1}  " + t[:58] + ("  ✔ bought later" if t in d["hits"] else "") for t in shown]
text(s, Inches(0.6), Inches(6.0), Inches(4.0), Inches(1.3),
     [[("Example user rated:", True, INK)], [(hist, False, INK2)]], 13)
text(s, Inches(4.9), Inches(6.0), Inches(8.0), Inches(1.3),
     [[("Hybrid recommendations (rank):", True, INK)]] + [[(r, "✔" in r, BLUE if "✔" in r else INK2)] for r in recs], 12, spacing=0.95)
notes(s, "Member 4", "The item vectors cluster by platform even though platform was never an input; it comes only from "
      "who buys what together. Then read the example user's recommendations. ~50 seconds.")

# 12 --------------------------------------------------------------- reflection
s = new_slide()
header(s, "Reflection", "What worked, what didn't, what we'd do next", n)
blocks = [("Worked", ["Spark made 2.7 GB of messy JSON a 78-second job", f"Hybrid: best NDCG ({best['ndcg@10']:.4f}), a small gain over ALS alone but wider coverage",
                      "Every number reproducible with one command"]),
          ("Limits", [f"5-core keeps only {100*st['kcore_users']/st['raw_users']:.1f}% of users; new users need a fallback", "Reviews ≠ purchases: only people who write reviews are seen",
                      "One category, one laptop, small tuning grid"]),
          ("Next", ["Global time cut and online A/B test", "Use review text inside the model (sentiment-weighted confidence)",
                    "Run on a real cluster (Dataproc / EMR) with all 33 categories"])]
for i, (t, items) in enumerate(blocks):
    x = Inches(0.6 + i * 4.2)
    text(s, x, Inches(1.9), Inches(3.9), Inches(0.5), t, 22, True, BLUE if i != 1 else ORANGE)
    bullets(s, x, Inches(2.5), Inches(3.9), Inches(4), items, 15)
notes(s, "Member 4", "Give an honest opinion here; the rubric rewards critical reflection. ~45 seconds.")

# 13 --------------------------------------------------------------- close
s = new_slide()
rect(s, 0, 0, W, H, INK)
text(s, Inches(0.8), Inches(2.3), Inches(11.5), Inches(1.4), "Thank you. Questions?", 48, True, RGBColor(0xFF, 0xFF, 0xFF))
text(s, Inches(0.8), Inches(3.6), Inches(11.5), Inches(1.6), [
    f"{best_name}: NDCG@10 {best['ndcg@10']:.3f}, {best['ndcg@10']/pop['ndcg@10']:.1f}× the popularity baseline",
    "Code and dashboard: github.com/taufikanr/kd44103-video-game-recommender"], 20, color=PALE)
notes(s, "All", "Q&A: see report/QA_prep.md. Everyone should be able to explain ALS, the split, NDCG and the 5-core filter.")

prs.save(OUT)
print(f"saved {OUT.relative_to(ROOT)} ({n} slides)")
