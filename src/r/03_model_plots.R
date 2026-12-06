# AI-assisted (Claude Code, Anthropic), 2026-12-06
# Step 6: figures for the model comparison (reads outputs/tables from step 5).
# Run from the project root:  Rscript src/r/03_model_plots.R

source(file.path(dirname(sub("^--file=", "", grep("^--file=", commandArgs(FALSE), value = TRUE))), "theme.R"))
suppressPackageStartupMessages({
  library(tidyr)
  library(jsonlite)
  library(patchwork)
})

for (f in c("model_comparison.csv", "metrics_at_k.csv", "als_grid.csv",
            "ndcg_by_user_segment.csv", "rating_prediction.csv", "item_factors_implicit.csv"))
  need(file.path(TAB_DIR, f), "Run src/spark/03_train_evaluate.py first.")

MODELS <- c("Random", "Popularity", "ALS explicit", "Content TF-IDF", "ALS implicit", "Hybrid")
MODEL_COL <- setNames(unname(PAL[c("red", "yellow", "magenta", "aqua", "blue", "orange")]), MODELS)
summ <- fromJSON(file.path(TAB_DIR, "model_summary.json"))
cap_eval <- sprintf("Temporal split (last 20%% of each user's ratings = test); %s random test users; items already rated are excluded",
                    format(summ$eval_users, big.mark = ","))

# ---- Fig 9: headline comparison -------------------------------------------------
comp <- read.csv(file.path(TAB_DIR, "model_comparison.csv"), check.names = FALSE)
long <- comp |>
  select(model, `precision@10`, `recall@10`, `ndcg@10`, `coverage@10`) |>
  pivot_longer(-model, names_to = "metric", values_to = "value") |>
  mutate(metric = factor(metric, levels = c("precision@10", "recall@10", "ndcg@10", "coverage@10"),
                         labels = c("Precision@10", "Recall@10", "NDCG@10", "Catalogue coverage@10")),
         model = factor(model, levels = MODELS)) |>
  group_by(metric) |> mutate(best = value == max(value)) |> ungroup()
p9 <- ggplot(long, aes(value, model, fill = best)) +
  geom_col(width = 0.62) +
  geom_text(aes(label = ifelse(value < 0.1, sprintf("%.4f", value), sprintf("%.3f", value))),
            hjust = -0.1, size = 3.1, colour = INK) +
  facet_wrap(~metric, scales = "free_x", nrow = 1) +
  scale_fill_manual(values = c(`TRUE` = unname(PAL["blue"]), `FALSE` = "#b6d5f8"), guide = "none") +
  scale_x_continuous(expand = expansion(mult = c(0, 0.45)), n.breaks = 3) +
  labs(title = "Implicit ALS and the hybrid give the most accurate top-10 lists",
       subtitle = "Ranking quality on held-out ratings (dark bar = best in each panel; random wins coverage only because it is random).\nPopularity is a strong baseline; explicit ALS is not.",
       x = NULL, y = NULL, caption = cap_eval) +
  theme_pub(10) + theme(panel.grid.major.y = element_blank())
save_fig(p9, "fig09_model_comparison", 11, 4.6)

# ---- Fig 10: recall@K curves ----------------------------------------------------
curves <- read.csv(file.path(TAB_DIR, "metrics_at_k.csv")) |>
  mutate(model = factor(model, levels = MODELS))
p10 <- ggplot(curves, aes(k, recall, colour = model)) +
  geom_line(linewidth = 0.8) + geom_point(size = 2.2) +
  scale_colour_manual(values = MODEL_COL, name = NULL) +
  scale_x_continuous(breaks = c(5, 10, 20, 50)) +
  scale_y_continuous(labels = percent_format(accuracy = 1)) +
  labs(title = "Recall grows with list length; the gap between models stays",
       subtitle = "Share of each user's held-out items found in their top-K recommendations",
       x = "K (length of recommendation list)", y = "Recall@K", caption = cap_eval) +
  theme_pub() + theme(legend.position = "top")
save_fig(p10, "fig10_recall_at_k", 8.5, 5)

# ---- Fig 11: ALS tuning grid ----------------------------------------------------
grid <- read.csv(file.path(TAB_DIR, "als_grid.csv"))
ex <- grid |> filter(model == "ALS explicit")
heat <- function(d, fill, title, lab_fmt, best_fun, rev_scale = FALSE) {
  d$best <- d[[fill]] == best_fun(d[[fill]])
  ggplot(d, aes(factor(regParam), factor(rank), fill = .data[[fill]])) +
    geom_tile(colour = "white", linewidth = 1.2) +
    geom_text(aes(label = sprintf(lab_fmt, .data[[fill]]), fontface = ifelse(best, "bold", "plain")),
              colour = ifelse(d$best, "white", INK), size = 3.6) +
    scale_fill_gradient(low = "#cce3fd", high = "#0f4a96", trans = if (rev_scale) "reverse" else "identity",
                        guide = "none") +
    labs(title = title, x = "regParam (lambda)", y = "rank (latent factors)") +
    theme_pub(10) + theme(panel.grid = element_blank())
}
p11a <- heat(ex, "val_rmse", "Validation RMSE (lower = better)", "%.3f", min, rev_scale = TRUE)
p11b <- heat(ex, "val_ndcg10", "Validation NDCG@10 (higher = better)", "%.4f", max)
im <- grid |> filter(model == "ALS implicit")
p11c <- heat(im |> mutate(regParam = alpha), "val_ndcg10", "Implicit ALS: NDCG@10 by alpha", "%.4f", max) +
  labs(x = "alpha (confidence scaling)")
p11 <- (p11a | p11b | p11c) + plot_annotation(
  title = "Tuning ALS: the setting with the best RMSE is not the one that ranks best",
  subtitle = "Spark MLlib ALS fitted on the inner training split, scored on the validation split (bold = best cell)",
  theme = theme_pub())
save_fig(p11, "fig11_als_tuning", 12, 4.4)

# ---- Fig 12: cold-start by user activity ---------------------------------------
seg <- read.csv(file.path(TAB_DIR, "ndcg_by_user_segment.csv")) |>
  mutate(model = factor(model, levels = MODELS),
         segment = factor(segment, levels = c("4-5", "6-10", "11-20", "21+")))
seg_ends <- seg |> filter(segment == "21+")
p12 <- ggplot(seg, aes(segment, ndcg10, colour = model, group = model)) +
  geom_line(linewidth = 0.8) + geom_point(size = 2.4) +
  geom_text(data = seg_ends, aes(label = model), hjust = -0.12, size = 3.2, show.legend = FALSE) +
  scale_colour_manual(values = MODEL_COL, name = NULL) +
  scale_x_discrete(expand = expansion(add = c(0.4, 1.3))) +
  labs(title = "ALS beats popularity most clearly for light users; the gap narrows for heavy raters",
       subtitle = "NDCG@10 by number of ratings the user has in the training split",
       x = "User's training ratings", y = "NDCG@10", caption = cap_eval) +
  theme_pub()
save_fig(p12, "fig12_user_segments", 8.5, 5)

# ---- Fig 13: item latent space ---------------------------------------------------
fac <- read.csv(file.path(TAB_DIR, "item_factors_implicit.csv"))
X <- as.matrix(fac[, grep("^f[0-9]+$", names(fac))])
pc <- prcomp(X, center = TRUE, scale. = FALSE)
var_exp <- summary(pc)$importance[2, 1:2]
emb <- tibble(PC1 = pc$x[, 1], PC2 = pc$x[, 2], platform = fac$platform)
main_plat <- c("Nintendo", "PlayStation", "Xbox", "PC / Mac")

# Quantify it: how often are an item's 10 nearest neighbours (cosine similarity
# of ALS factors) on the same platform, versus what chance would give?
set.seed(42)
Xn  <- X / sqrt(rowSums(X^2))
qi  <- sample(nrow(Xn), 3000)
sim <- Xn[qi, ] %*% t(Xn)
sim[cbind(seq_along(qi), qi)] <- -Inf                  # drop the item itself
nn  <- t(apply(sim, 1, function(r) order(r, decreasing = TRUE)[1:10]))
same <- mean(fac$platform[nn] == rep(fac$platform[qi], 10))
chance <- sum((table(fac$platform) / nrow(fac))^2)
writeLines(jsonlite::toJSON(list(knn10_same_platform = same, chance = chance), auto_unbox = TRUE),
           file.path(TAB_DIR, "latent_platform_agreement.json"))
message(sprintf("  10-NN same platform: %.1f%% vs chance %.1f%%", 100 * same, 100 * chance))
bg <- emb |> select(PC1, PC2)
fg <- emb |> filter(platform %in% main_plat) |> mutate(platform = factor(platform, levels = main_plat))
lim <- function(v) quantile(v, c(0.005, 0.995))
p13 <- ggplot() +
  geom_point(data = bg, aes(PC1, PC2), colour = "#d9d9d9", size = 0.25, alpha = 0.5) +
  geom_point(data = fg, aes(PC1, PC2), colour = PAL["blue"], size = 0.35, alpha = 0.35) +
  facet_wrap(~platform, nrow = 1) +
  coord_cartesian(xlim = lim(emb$PC1), ylim = lim(emb$PC2)) +
  labs(title = "ALS groups items by platform without ever seeing the platform labels",
       subtitle = sprintf(paste0("An item's 10 nearest neighbours in ALS factor space share its platform %.0f%% of the time (chance: %.0f%%).\n",
                                 "Below: factors projected on 2 principal components (only %.0f%% of variance, so the picture understates it). Grey = all items."),
                          100 * same, 100 * chance, 100 * sum(var_exp)),
       x = "PC1", y = "PC2", caption = "Platform labels come from the JSON metadata and were not used in training") +
  theme_pub(10) + theme(axis.text = element_blank())
save_fig(p13, "fig13_item_latent_space", 11, 3.8)

# ---- Fig 14: rating prediction --------------------------------------------------
rp <- read.csv(file.path(TAB_DIR, "rating_prediction.csv")) |>
  mutate(model = factor(model, levels = rev(c("Global mean", "User mean", "Item mean", "ALS explicit"))))
p14 <- ggplot(rp, aes(rmse, model)) +
  geom_col(fill = ifelse(rp$rmse == min(rp$rmse), PAL["blue"], "#b6d5f8"), width = 0.6) +
  geom_text(aes(label = sprintf("RMSE %.3f   MAE %.3f", rmse, mae)), hjust = -0.05, size = 3.4, colour = INK) +
  scale_x_continuous(expand = expansion(mult = c(0, 0.6))) +
  labs(title = "At predicting the star itself, explicit ALS does not beat each user's own average",
       subtitle = "Error on held-out test ratings (lower is better)",
       x = "RMSE (stars)", y = NULL) +
  theme_pub() + theme(panel.grid.major.y = element_blank())
save_fig(p14, "fig14_rating_prediction", 8, 3.6)

message("Model figures done")
