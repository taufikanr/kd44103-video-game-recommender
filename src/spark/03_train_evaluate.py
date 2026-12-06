# AI-assisted (Claude Code, Anthropic), 2026-12-06
"""
Step 5: train and compare recommenders on the 5-core ratings.

Models
  1. Random            - lower bound
  2. Popularity        - most-rated items in train (non-personalised baseline)
  3. ALS explicit      - Spark MLlib ALS on star ratings (rating prediction)
  4. ALS implicit      - Spark MLlib ALS, implicitPrefs=True (confidence = 1 + alpha*r)
  5. Content TF-IDF    - Spark ML TF-IDF over item title/features/description
  6. Hybrid            - weighted blend of ALS implicit and content scores

Protocol
  * Temporal per-user split: each user's latest 20% of ratings -> test.
    The same rule applied again to train gives a validation set for tuning.
  * Hyper-parameters chosen on validation only; final numbers on test.
  * Ranking metrics @K over all items the user has not rated in train:
    Precision, Recall, NDCG, HitRate, plus catalogue coverage.
  * Rating-prediction metrics (RMSE, MAE) for explicit ALS vs. bias baselines.
"""
import json
import sqlite3
import sys
import time

import numpy as np
import pandas as pd
import scipy.sparse as sp
from pyspark.ml.evaluation import RankingEvaluator, RegressionEvaluator
from pyspark.ml.feature import (IDF, HashingTF, Normalizer, RegexTokenizer,
                                StopWordsRemover)
from pyspark.ml.recommendation import ALS
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import META_CLEAN, PROC, SEED, TABLES, get_spark, require

RATINGS_INDEXED = PROC / "ratings_indexed.parquet"
KS = [5, 10, 20, 50]
EVAL_USERS = 10_000        # same random users for every model (fair comparison)
BATCH = 2_000
TEST_FRAC = 0.2

rng = np.random.default_rng(SEED)


def log(msg):
    print(f"[model] {msg}", flush=True)


# ----------------------------------------------------------------------------
# Data split
# ----------------------------------------------------------------------------
def temporal_split(df, frac=TEST_FRAC):
    """Latest `frac` of each user's ratings (at least one) go to the holdout."""
    w = Window.partitionBy("user_idx").orderBy("ts", "item_idx")
    n = Window.partitionBy("user_idx")
    tagged = (df.withColumn("rn", F.row_number().over(w))
              .withColumn("n", F.count("*").over(n))
              .withColumn("n_hold", F.greatest(F.lit(1), F.round(F.col("n") * frac).cast("int")))
              .withColumn("is_hold", F.col("rn") > F.col("n") - F.col("n_hold")))
    cols = ["user_idx", "item_idx", "rating", "ts"]
    return (tagged.filter(~F.col("is_hold")).select(cols).cache(),
            tagged.filter(F.col("is_hold")).select(cols).cache())


def to_csr(pdf, n_users, n_items, values=None):
    v = np.ones(len(pdf), dtype=np.float32) if values is None else pdf[values].to_numpy(np.float32)
    return sp.csr_matrix((v, (pdf.user_idx.to_numpy(), pdf.item_idx.to_numpy())),
                         shape=(n_users, n_items))


# ----------------------------------------------------------------------------
# Ranking metrics (vectorised over a batch of users)
# ----------------------------------------------------------------------------
class RankingAccumulator:
    def __init__(self, n_items, ks=KS):
        self.ks = ks
        self.sums = {f"{m}@{k}": 0.0 for k in ks for m in ("precision", "recall", "ndcg", "hit")}
        self.n = 0
        self.rec_items = {k: set() for k in ks}
        self.n_items = n_items
        self.per_user = []        # (user_idx, ndcg@10) for segment analysis
        self.top10 = {}           # user -> top-10 list (for Spark cross-check)

    def add(self, users, scores, holdout_csr, keep_top10=False):
        kmax = max(self.ks)
        top = np.argpartition(-scores, kmax, axis=1)[:, :kmax]
        order = np.take_along_axis(scores, top, 1).argsort(axis=1)[:, ::-1]
        top = np.take_along_axis(top, order, 1)
        discounts = 1.0 / np.log2(np.arange(2, kmax + 2))
        for row, u in enumerate(users):
            truth = holdout_csr.indices[holdout_csr.indptr[u]:holdout_csr.indptr[u + 1]]
            if len(truth) == 0:
                continue
            hits = np.isin(top[row], truth)
            self.n += 1
            for k in self.ks:
                h = hits[:k]
                nh = h.sum()
                idcg = discounts[:min(len(truth), k)].sum()
                ndcg = (discounts[:k] * h).sum() / idcg
                self.sums[f"precision@{k}"] += nh / k
                self.sums[f"recall@{k}"] += nh / len(truth)
                self.sums[f"ndcg@{k}"] += ndcg
                self.sums[f"hit@{k}"] += float(nh > 0)
                self.rec_items[k].update(top[row, :k].tolist())
                if k == 10:
                    self.per_user.append((int(u), ndcg))
            if keep_top10:
                self.top10[int(u)] = top[row, :10].tolist()

    def result(self):
        out = {k: v / max(self.n, 1) for k, v in self.sums.items()}
        for k in self.ks:
            out[f"coverage@{k}"] = len(self.rec_items[k]) / self.n_items
        out["n_users"] = self.n
        return out


def evaluate(score_fn, users, seen_csr, holdout_csr, n_items, keep_top10=False):
    acc = RankingAccumulator(n_items)
    for start in range(0, len(users), BATCH):
        ub = users[start:start + BATCH]
        s = score_fn(ub).astype(np.float32, copy=True)
        # never recommend what the user already rated in the training data
        seen = seen_csr[ub]
        s[seen.nonzero()] = -np.inf
        acc.add(ub, s, holdout_csr, keep_top10)
    return acc


# ----------------------------------------------------------------------------
# Scorers
# ----------------------------------------------------------------------------
def als_scorer(model, n_users, n_items):
    """Pull ALS factor matrices into NumPy so every model is ranked the same way.
    Items with no factor (cold items that only appear in the holdout) get -inf."""
    uf = model.userFactors.toPandas()
    itf = model.itemFactors.toPandas()
    rank = len(uf.features.iloc[0])
    U = np.zeros((n_users, rank), np.float32)
    V = np.zeros((n_items, rank), np.float32)
    U[uf.id.to_numpy()] = np.vstack(uf.features.to_numpy())
    V[itf.id.to_numpy()] = np.vstack(itf.features.to_numpy())
    cold = np.ones(n_items, bool)
    cold[itf.id.to_numpy()] = False

    def score(ub):
        s = U[ub] @ V.T
        s[:, cold] = -np.inf
        return s
    return score, V, ~cold


def popularity_scorer(train_csr):
    pop = np.asarray(train_csr.sum(axis=0)).ravel().astype(np.float32)
    return lambda ub: np.tile(pop, (len(ub), 1))


def random_scorer(n_items):
    return lambda ub: rng.random((len(ub), n_items), dtype=np.float32)


def item_tfidf(spark, n_items):
    """TF-IDF vectors for the 5-core items, built with Spark ML, returned as CSR."""
    items = (spark.read.parquet(str(META_CLEAN)).select("parent_asin", "item_text")
             .join(spark.read.parquet(str(PROC / "item_index.parquet")), "parent_asin")
             .fillna("", ["item_text"]))
    tok = RegexTokenizer(inputCol="item_text", outputCol="tokens", pattern="[^a-z0-9]+", minTokenLength=2)
    sw = StopWordsRemover(inputCol="tokens", outputCol="words")
    tf = HashingTF(inputCol="words", outputCol="tf", numFeatures=1 << 15)
    feats = tf.transform(sw.transform(tok.transform(items)))
    idf = IDF(inputCol="tf", outputCol="tfidf", minDocFreq=3).fit(feats)
    vecs = Normalizer(inputCol="tfidf", outputCol="vec").transform(idf.transform(feats))
    rows = vecs.select("item_idx", "vec").toPandas()
    data, idx, ptr = [], [], [0]
    lookup = dict(zip(rows.item_idx, rows.vec))
    for i in range(n_items):
        v = lookup.get(i)
        if v is not None:
            data.extend(v.values)
            idx.extend(v.indices)
        ptr.append(len(data))
    return sp.csr_matrix((np.array(data, np.float32), np.array(idx), np.array(ptr)),
                         shape=(n_items, 1 << 15))


def content_scorer(train_df, item_vecs, n_users):
    """User profile = rating-weighted mean of the TF-IDF vectors they rated
    (weight = rating - user mean, so disliked items push the profile away)."""
    d = train_df.copy()
    d["w"] = d.rating - d.groupby("user_idx").rating.transform("mean") + 0.5
    W = to_csr(d, n_users, item_vecs.shape[0], "w")
    profiles = W @ item_vecs                       # users x vocab (sparse)

    def score(ub):
        dense_profiles = profiles[ub].toarray()              # batch x vocab
        return np.asarray(item_vecs @ dense_profiles.T).T    # batch x items
    return score


def minmax_rows(s):
    s = np.where(np.isfinite(s), s, np.nan)
    lo = np.nanmin(s, axis=1, keepdims=True)
    hi = np.nanmax(s, axis=1, keepdims=True)
    out = (s - lo) / np.where(hi - lo > 0, hi - lo, 1)
    return np.nan_to_num(out, nan=0.0)


def hybrid_scorer(f_als, f_content, w):
    return lambda ub: w * minmax_rows(f_als(ub)) + (1 - w) * minmax_rows(f_content(ub))


# ----------------------------------------------------------------------------
def fit_als(train_sdf, implicit, rank, reg, alpha=1.0, iters=15):
    als = ALS(userCol="user_idx", itemCol="item_idx", ratingCol="rating",
              rank=rank, regParam=reg, maxIter=iters, implicitPrefs=implicit,
              alpha=alpha, nonnegative=False, coldStartStrategy="drop",
              seed=SEED, checkpointInterval=5)
    t = time.time()
    model = als.fit(train_sdf)
    model.userFactors.count()            # force training
    return model, time.time() - t


def main():
    require(RATINGS_INDEXED, "Run src/spark/02_build_store.py first.")
    TABLES.mkdir(parents=True, exist_ok=True)
    t_all = time.time()
    spark = get_spark("03_train_evaluate", memory="10g")

    ratings = spark.read.parquet(str(RATINGS_INDEXED)).cache()
    n_users = ratings.agg(F.max("user_idx")).first()[0] + 1
    n_items = ratings.agg(F.max("item_idx")).first()[0] + 1
    log(f"{ratings.count():,} ratings, {n_users:,} users, {n_items:,} items")

    # item id <-> asin/title map (from the SQL store), used by the content model and the demo
    con = sqlite3.connect(PROC / "recsys.db")
    item_map = pd.read_sql("SELECT item_idx, parent_asin, title, platform, item_type "
                           "FROM items WHERE in_5core = 1", con)
    con.close()
    spark.createDataFrame(item_map[["item_idx", "parent_asin"]]).write.mode("overwrite") \
        .parquet(str(PROC / "item_index.parquet"))

    train, test = temporal_split(ratings)
    inner, val = temporal_split(train)
    split_info = {"train": train.count(), "test": test.count(),
                  "train_inner": inner.count(), "validation": val.count()}
    log(f"split: {split_info}")

    p_train, p_test = train.toPandas(), test.toPandas()
    p_inner, p_val = inner.toPandas(), val.toPandas()
    train_csr = to_csr(p_train, n_users, n_items)
    test_csr = to_csr(p_test, n_users, n_items)
    inner_csr = to_csr(p_inner, n_users, n_items)
    val_csr = to_csr(p_val, n_users, n_items)
    cold_test = ~np.isin(p_test.item_idx.unique(), p_train.item_idx.unique())
    split_info["test_items_unseen_in_train"] = int(cold_test.sum())

    val_users = rng.choice(np.unique(p_val.user_idx), EVAL_USERS, replace=False)
    test_users = rng.choice(np.unique(p_test.user_idx), EVAL_USERS, replace=False)
    val_users.sort(); test_users.sort()

    # ---------------- 1. tuning on validation ----------------
    grid_rows = []
    rmse_eval = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction")
    for rank in (16, 32, 64):
        for reg in (0.05, 0.1, 0.3, 0.6, 1.0):
            m, secs = fit_als(inner, False, rank, reg)
            rmse = rmse_eval.evaluate(m.transform(val))
            f, _, _ = als_scorer(m, n_users, n_items)
            ndcg = evaluate(f, val_users, inner_csr, val_csr, n_items).result()["ndcg@10"]
            grid_rows.append(dict(model="ALS explicit", rank=rank, regParam=reg, alpha=None,
                                  val_rmse=rmse, val_ndcg10=ndcg, fit_sec=secs))
            log(f"explicit rank={rank} reg={reg}: RMSE {rmse:.4f} NDCG@10 {ndcg:.4f} ({secs:.0f}s)")
    for rank in (32, 64, 128):
        for alpha in (1.0, 10.0, 40.0):
            m, secs = fit_als(inner, True, rank, 0.1, alpha)
            f, _, _ = als_scorer(m, n_users, n_items)
            ndcg = evaluate(f, val_users, inner_csr, val_csr, n_items).result()["ndcg@10"]
            grid_rows.append(dict(model="ALS implicit", rank=rank, regParam=0.1, alpha=alpha,
                                  val_rmse=None, val_ndcg10=ndcg, fit_sec=secs))
            log(f"implicit rank={rank} alpha={alpha}: NDCG@10 {ndcg:.4f} ({secs:.0f}s)")
    grid = pd.DataFrame(grid_rows)
    grid.to_csv(TABLES / "als_grid.csv", index=False)

    ex = grid[grid.model == "ALS explicit"]
    best_ex_rmse = ex.loc[ex.val_rmse.idxmin()]
    best_ex = best_ex_rmse          # explicit ALS is tuned for its own objective (RMSE)
    im = grid[grid.model == "ALS implicit"]
    best_im = im.loc[im.val_ndcg10.idxmax()]
    log(f"best explicit (RMSE): rank {best_ex['rank']}, reg {best_ex.regParam}; "
        f"best implicit (NDCG): rank {best_im['rank']}, alpha {best_im.alpha}")

    # hybrid weight on validation
    item_vecs = item_tfidf(spark, n_items)
    m_im_val, _ = fit_als(inner, True, int(best_im["rank"]), 0.1, float(best_im.alpha))
    f_im_val, _, _ = als_scorer(m_im_val, n_users, n_items)
    f_ct_val = content_scorer(p_inner, item_vecs, n_users)
    hyb_rows = []
    for w in (0.0, 0.5, 0.7, 0.8, 0.9, 1.0):
        ndcg = evaluate(hybrid_scorer(f_im_val, f_ct_val, w), val_users, inner_csr, val_csr,
                        n_items).result()["ndcg@10"]
        hyb_rows.append(dict(weight_als=w, val_ndcg10=ndcg))
        log(f"hybrid w_als={w}: NDCG@10 {ndcg:.4f}")
    hyb = pd.DataFrame(hyb_rows)
    hyb.to_csv(TABLES / "hybrid_weight_tuning.csv", index=False)
    inner_blend = hyb[(hyb.weight_als > 0) & (hyb.weight_als < 1)]
    best_w = float(inner_blend.loc[inner_blend.val_ndcg10.idxmax()].weight_als)

    # ---------------- 2. final fit on full train, evaluate on test ----------------
    results, curves, segs = [], [], []
    fit_times = {}

    m_ex, fit_times["ALS explicit"] = fit_als(train, False, int(best_ex["rank"]), float(best_ex.regParam))
    m_im, fit_times["ALS implicit"] = fit_als(train, True, int(best_im["rank"]), 0.1, float(best_im.alpha))
    f_ex, _, _ = als_scorer(m_ex, n_users, n_items)
    f_im, V_im, has_factor = als_scorer(m_im, n_users, n_items)
    t = time.time()
    f_ct = content_scorer(p_train, item_vecs, n_users)
    fit_times["Content TF-IDF"] = time.time() - t
    fit_times["Hybrid"] = fit_times["ALS implicit"] + fit_times["Content TF-IDF"]
    fit_times["Popularity"] = 0.0
    fit_times["Random"] = 0.0

    scorers = {"Random": random_scorer(n_items),
               "Popularity": popularity_scorer(train_csr),
               "ALS explicit": f_ex,
               "ALS implicit": f_im,
               "Content TF-IDF": f_ct,
               "Hybrid": hybrid_scorer(f_im, f_ct, best_w)}
    accs = {}
    for name, fn in scorers.items():
        t = time.time()
        acc = evaluate(fn, test_users, train_csr, test_csr, n_items, keep_top10=(name == "ALS implicit"))
        accs[name] = acc
        r = acc.result()
        r.update(model=name, fit_sec=fit_times[name], eval_sec=time.time() - t)
        results.append(r)
        for k in KS:
            curves.append(dict(model=name, k=k, recall=r[f"recall@{k}"], ndcg=r[f"ndcg@{k}"],
                               precision=r[f"precision@{k}"]))
        log(f"TEST {name:15s} P@10 {r['precision@10']:.4f} R@10 {r['recall@10']:.4f} "
            f"NDCG@10 {r['ndcg@10']:.4f} Hit@10 {r['hit@10']:.3f} Cov@10 {r['coverage@10']:.3f}")

    comp = pd.DataFrame(results)
    cols = ["model"] + [c for c in comp.columns if c != "model"]
    comp[cols].to_csv(TABLES / "model_comparison.csv", index=False)
    pd.DataFrame(curves).to_csv(TABLES / "metrics_at_k.csv", index=False)

    # ALS implicit on ALL test users (not just the 10k sample) as a robustness check
    all_test_users = np.unique(p_test.user_idx)
    full = evaluate(f_im, all_test_users, train_csr, test_csr, n_items).result()
    log(f"ALS implicit on all {full['n_users']:,} test users: NDCG@10 {full['ndcg@10']:.4f}")

    # Cross-check our NumPy metrics with Spark MLlib's RankingEvaluator
    truth = {u: test_csr.indices[test_csr.indptr[u]:test_csr.indptr[u + 1]].tolist()
             for u in accs["ALS implicit"].top10}
    check_df = spark.createDataFrame(
        [([float(x) for x in accs["ALS implicit"].top10[u]], [float(x) for x in truth[u]])
         for u in truth], "prediction array<double>, label array<double>")
    spark_check = {}
    for metric in ("precisionAtK", "recallAtK", "ndcgAtK"):
        spark_check[metric] = RankingEvaluator(metricName=metric, k=10).evaluate(check_df)
    log(f"Spark RankingEvaluator check (ALS implicit): {spark_check}")

    # Segment analysis: NDCG@10 by how many training ratings the user has
    n_train = np.diff(train_csr.indptr)
    for name in ("Popularity", "ALS explicit", "ALS implicit", "Content TF-IDF", "Hybrid"):
        for u, nd in accs[name].per_user:
            segs.append((name, int(n_train[u]), nd))
    seg = pd.DataFrame(segs, columns=["model", "n_train", "ndcg10"])
    seg["segment"] = pd.cut(seg.n_train, [0, 5, 10, 20, 10_000],
                            labels=["4-5", "6-10", "11-20", "21+"])
    seg_tab = seg.groupby(["model", "segment"], observed=True).agg(
        ndcg10=("ndcg10", "mean"), n_users=("ndcg10", "size")).reset_index()
    seg_tab.to_csv(TABLES / "ndcg_by_user_segment.csv", index=False)

    # Rating prediction: explicit ALS vs simple baselines on the test ratings
    mu = p_train.rating.mean()
    item_mean = p_train.groupby("item_idx").rating.mean()
    user_mean = p_train.groupby("user_idx").rating.mean()
    t_pred = p_test.copy()
    t_pred["global"] = mu
    t_pred["item_mean"] = t_pred.item_idx.map(item_mean).fillna(mu)
    t_pred["user_mean"] = t_pred.user_idx.map(user_mean).fillna(mu)
    als_pred = m_ex.transform(test).select("user_idx", "item_idx", "prediction").toPandas()
    t_pred = t_pred.merge(als_pred, on=["user_idx", "item_idx"], how="left")
    t_pred["als"] = t_pred.prediction.clip(1, 5).fillna(t_pred.item_mean)
    rp = []
    for col, label in (("global", "Global mean"), ("user_mean", "User mean"),
                       ("item_mean", "Item mean"), ("als", "ALS explicit")):
        err = t_pred[col] - t_pred.rating
        rp.append(dict(model=label, rmse=float(np.sqrt((err ** 2).mean())),
                       mae=float(err.abs().mean())))
    pd.DataFrame(rp).to_csv(TABLES / "rating_prediction.csv", index=False)
    log(f"rating prediction: {rp}")

    # Item latent factors (ALS implicit) for the R latent-space plot
    fac = pd.DataFrame(V_im[has_factor], columns=[f"f{i}" for i in range(V_im.shape[1])])
    fac.insert(0, "item_idx", np.where(has_factor)[0])
    fac.merge(item_map, on="item_idx").to_csv(TABLES / "item_factors_implicit.csv", index=False)

    # Demo: three users' history and their top-10 from the hybrid model
    title = item_map.set_index("item_idx").title
    demo = []
    fh = scorers["Hybrid"]
    for u in test_users[[0, 1, 2]]:
        s = fh(np.array([u])).ravel()
        s[train_csr[u].indices] = -np.inf
        top = np.argsort(-s)[:10]
        demo.append(dict(user_idx=int(u),
                         history=[title.get(i, "?") for i in train_csr[u].indices[:8]],
                         held_out=[title.get(i, "?") for i in test_csr[u].indices],
                         recommended=[title.get(i, "?") for i in top],
                         hits=[title.get(i, "?") for i in top if test_csr[u, i] > 0]))
    (TABLES / "demo_recommendations.json").write_text(json.dumps(demo, indent=2, ensure_ascii=False))

    summary = dict(split=split_info, best_explicit=dict(rank=int(best_ex["rank"]), regParam=float(best_ex.regParam)),
                   best_implicit=dict(rank=int(best_im["rank"]), alpha=float(best_im.alpha), regParam=0.1),
                   best_hybrid_weight_als=best_w, eval_users=EVAL_USERS,
                   als_implicit_all_test_users=full, spark_ranking_evaluator_check=spark_check,
                   runtime_sec=round(time.time() - t_all, 1))
    (TABLES / "model_summary.json").write_text(json.dumps(summary, indent=2, default=float))
    log(f"done in {summary['runtime_sec']} s")
    spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        import traceback
        traceback.print_exc()
        print(f"[model] FAILED: {type(exc).__name__}: {str(exc)[:500]}", file=sys.stderr)
        sys.exit(1)
