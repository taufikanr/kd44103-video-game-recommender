# AI-assisted (Claude Code, Anthropic), 2026-12-06
# Step 3: run the SQL queries against the SQLite store and draw the EDA figures.
# Run from the project root:  Rscript src/r/01_sql_eda.R

source(file.path(dirname(sub("^--file=", "", grep("^--file=", commandArgs(FALSE), value = TRUE))), "theme.R"))
suppressPackageStartupMessages({
  library(DBI)
  library(RSQLite)
  library(jsonlite)
  library(tidyr)
  library(patchwork)
})

need(DB_PATH, "Run the Spark steps (01, 02) first.")
con <- dbConnect(RSQLite::SQLite(), DB_PATH)
on.exit(dbDisconnect(con), add = TRUE)

# ---- 1. Run every named query in analysis_queries.sql -------------------------
sql_text <- paste(readLines(file.path(ROOT, "src", "sql", "analysis_queries.sql")), collapse = "\n")
blocks   <- strsplit(sql_text, "-- name: ")[[1]][-1]
q <- list()
for (b in blocks) {
  name <- trimws(sub("\n.*", "", b))
  body <- sub("^[^\n]*\n", "", b)
  res  <- tryCatch(dbGetQuery(con, body),
                   error = function(e) { warning("query ", name, " failed: ", conditionMessage(e)); NULL })
  if (!is.null(res)) {
    q[[name]] <- res
    write.csv(res, file.path(TAB_DIR, paste0("sql_", name, ".csv")), row.names = FALSE)
    message("  query ", name, ": ", nrow(res), " rows")
  }
}

stats <- fromJSON(file.path(TAB_DIR, "ingest_stats.json"))

# ---- Fig 1: pipeline funnel ----------------------------------------------------
funnel <- tibble(
  stage = c("Raw JSON reviews", "After cleaning\n& de-duplication", "5-core ratings\n(ALS input)"),
  n     = c(stats$raw_reviews, stats$dedup_reviews, stats$kcore_ratings)
) |> mutate(stage = factor(stage, levels = rev(stage)),
            lab = paste0(comma(n), "  (", percent(n / n[1], 0.1), ")"))
p1 <- ggplot(funnel, aes(n, stage)) +
  geom_col(fill = PAL["blue"], width = 0.6) +
  geom_text(aes(label = lab), hjust = -0.05, colour = INK, size = 3.6) +
  scale_x_continuous(labels = label_number(scale_cut = cut_short_scale()),
                     expand = expansion(mult = c(0, 0.35))) +
  labs(title = "From 4.6 million raw reviews to an 815k-rating training set",
       subtitle = sprintf("Users %s -> %s, items %s -> %s, matrix density %.4f%% -> %.3f%%",
                          comma(stats$raw_users), comma(stats$kcore_users),
                          comma(stats$raw_items), comma(stats$kcore_items),
                          stats$raw_density_pct, stats$kcore_density_pct),
       x = "Number of reviews / ratings", y = NULL, caption = SOURCE_CAPTION) +
  theme_pub() + theme(panel.grid.major.y = element_blank())
save_fig(p1, "fig01_pipeline_funnel", 8, 3.8)

# ---- Fig 2: monthly volume and average rating (two panels, one axis each) ------
monthly <- dbGetQuery(con, "SELECT * FROM monthly_volume") |>
  mutate(month = as.Date(paste0(month, "-01"))) |>
  filter(month >= as.Date("2000-01-01"), month < as.Date("2023-09-01"))
pa <- ggplot(monthly, aes(month, n_reviews)) +
  geom_area(fill = PAL["blue"], alpha = 0.18) +
  geom_line(colour = PAL["blue"], linewidth = 0.6) +
  scale_y_continuous(labels = label_number(scale_cut = cut_short_scale())) +
  labs(y = "Reviews per month", x = NULL) + theme_pub()
pb <- ggplot(monthly |> filter(n_reviews >= 200), aes(month, avg_rating)) +
  geom_line(colour = PAL["orange"], linewidth = 0.6) +
  geom_smooth(method = "loess", span = 0.3, se = FALSE, colour = INK, linewidth = 0.5,
              formula = y ~ x) +
  labs(y = "Average star rating", x = NULL) + theme_pub()
p2 <- (pa / pb) + plot_annotation(
  title = "Review volume jumped after 2013; average ratings peaked around 2015 and slipped after",
  subtitle = "All 4.55M cleaned reviews, aggregated by month in Spark (months with < 200 reviews hidden in lower panel)",
  caption = SOURCE_CAPTION, theme = theme_pub())
save_fig(p2, "fig02_monthly_trend", 9, 6)

# ---- Fig 3: long tail of item popularity --------------------------------------
item_pop <- dbGetQuery(con, "SELECT item_idx, COUNT(*) AS n FROM ratings GROUP BY item_idx") |>
  arrange(desc(n)) |> mutate(rank = row_number(), cum_share = cumsum(n) / sum(n))
top20 <- item_pop$cum_share[ceiling(0.2 * nrow(item_pop))]
p3 <- ggplot(item_pop, aes(rank / max(rank), cum_share)) +
  geom_line(colour = PAL["blue"], linewidth = 0.8) +
  geom_abline(slope = 1, intercept = 0, colour = INK2, linetype = "dashed", linewidth = 0.4) +
  annotate("point", x = 0.2, y = top20, colour = PAL["blue"], size = 2.5) +
  annotate("text", x = 0.23, y = top20 - 0.04, hjust = 0, colour = INK, size = 3.6,
           label = sprintf("Top 20%% of items receive %.0f%% of ratings", 100 * top20)) +
  annotate("text", x = 0.62, y = 0.52, colour = INK2, size = 3.2, angle = 33,
           label = "perfect equality") +
  scale_x_continuous(labels = percent) + scale_y_continuous(labels = percent) +
  labs(title = "A long tail: a few blockbusters dominate the interactions",
       subtitle = "Cumulative share of 5-core ratings vs. share of items, items sorted by popularity",
       x = "Share of items (most popular first)", y = "Cumulative share of ratings",
       caption = SOURCE_CAPTION) + theme_pub()
save_fig(p3, "fig03_long_tail", 7, 5)

# ---- Fig 4: rating distribution -------------------------------------------------
rd <- q$rating_distribution
p4 <- ggplot(rd, aes(factor(rating), pct)) +
  geom_col(fill = PAL["blue"], width = 0.65) +
  geom_text(aes(label = paste0(pct, "%")), vjust = -0.4, colour = INK, size = 3.6) +
  scale_y_continuous(labels = function(x) paste0(x, "%"), expand = expansion(mult = c(0, 0.1))) +
  labs(title = "Ratings are J-shaped: most users give 5 stars",
       subtitle = "Distribution of star ratings in the 5-core training set (n = 814,586)",
       x = "Star rating", y = "Share of ratings", caption = SOURCE_CAPTION) +
  theme_pub() + theme(panel.grid.major.x = element_blank())
save_fig(p4, "fig04_rating_distribution", 7, 4.5)

# ---- Fig 5: platform summary ---------------------------------------------------
ps <- q$platform_summary |> filter(platform != "Unknown") |>
  mutate(platform = reorder(platform, n_ratings))
p5a <- ggplot(ps, aes(n_ratings, platform)) +
  geom_col(fill = PAL["blue"], width = 0.6) +
  scale_x_continuous(labels = label_number(scale_cut = cut_short_scale()),
                     expand = expansion(mult = c(0, 0.05))) +
  labs(x = "Ratings in 5-core", y = NULL, title = "Volume") +
  theme_pub() + theme(panel.grid.major.y = element_blank())
p5b <- ggplot(ps, aes(avg_rating, platform)) +
  geom_segment(aes(x = 3.9, xend = avg_rating, yend = platform), colour = GRID, linewidth = 1) +
  geom_point(colour = PAL["orange"], size = 3) +
  geom_text(aes(label = sprintf("%.2f", avg_rating)), hjust = -0.4, size = 3.3, colour = INK) +
  scale_x_continuous(limits = c(3.9, 4.5)) +
  labs(x = "Average star rating", y = NULL, title = "Satisfaction") +
  theme_pub() + theme(axis.text.y = element_blank(), panel.grid.major.y = element_blank())
p5 <- (p5a | p5b) + plot_annotation(
  title = "Nintendo and PlayStation lead on volume; ratings differ by under half a star",
  subtitle = "5-core ratings grouped by platform family (derived from the JSON category path)",
  caption = SOURCE_CAPTION, theme = theme_pub())
save_fig(p5, "fig05_platforms", 9, 4.8)

# ---- Fig 6: user activity -------------------------------------------------------
ua <- dbGetQuery(con, "SELECT n_ratings FROM users")
ua_bins <- ua |> count(n_ratings, name = "n_users")
p6 <- ggplot(ua_bins, aes(n_ratings, n_users)) +
  geom_point(colour = PAL["blue"], size = 1.6, alpha = 0.8) +
  scale_x_log10(breaks = c(5, 10, 20, 50, 100, 200, 500)) +
  scale_y_log10(labels = comma) +
  labs(title = "Most users rate only a handful of products",
       subtitle = sprintf("Ratings per user in the 5-core set (log-log). Median = %d, mean = %.1f",
                          as.integer(median(ua$n_ratings)), mean(ua$n_ratings)),
       x = "Ratings per user (log scale)", y = "Number of users (log scale)",
       caption = SOURCE_CAPTION) + theme_pub()
save_fig(p6, "fig06_user_activity", 7, 4.5)

message("EDA done: ", length(q), " SQL tables, 6 figures")
