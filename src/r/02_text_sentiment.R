# AI-assisted (Claude Code, Anthropic), 2026-12-06
# Step 4: text mining on the unstructured review text (tidytext).
#  - lexicon sentiment (Bing) per review, compared with the star rating
#  - TF-IDF: which words characterise 1-star vs 3-star vs 5-star reviews
# Run from the project root:  Rscript src/r/02_text_sentiment.R

source(file.path(dirname(sub("^--file=", "", grep("^--file=", commandArgs(FALSE), value = TRUE))), "theme.R"))
suppressPackageStartupMessages({
  library(DBI)
  library(RSQLite)
  library(tidytext)
  library(tidyr)
  library(stringr)
})

need(DB_PATH, "Run the Spark steps (01, 02) first.")
con <- dbConnect(RSQLite::SQLite(), DB_PATH)
reviews <- dbGetQuery(con, "SELECT review_id, rating, title, text, verified_purchase FROM review_text_sample")
dbDisconnect(con)
message("  reviews loaded: ", nrow(reviews))

# Clean: strip HTML line breaks and URLs, keep letters only for tokenising.
reviews <- reviews |>
  mutate(doc = paste(title, text),
         doc = str_replace_all(doc, "<br\\s*/?>|https?://\\S+", " "))

tokens <- reviews |>
  select(review_id, rating, doc) |>
  unnest_tokens(word, doc) |>
  filter(str_detect(word, "^[a-z']+$"))
message("  tokens: ", format(nrow(tokens), big.mark = ","))

# ---- Lexicon sentiment ---------------------------------------------------------
bing <- get_sentiments("bing")
# Negation handling (simple): a sentiment word right after "not/no/never/don't"
# flips polarity. Done with a lag over the token stream inside each review.
negators <- c("not", "no", "never", "don't", "dont", "isn't", "wasn't", "doesn't", "didn't", "can't")
scored <- tokens |>
  group_by(review_id) |>
  mutate(prev = lag(word, default = "")) |>
  ungroup() |>
  inner_join(bing, by = "word", relationship = "many-to-many") |>
  mutate(value = ifelse(sentiment == "positive", 1, -1),
         value = ifelse(prev %in% negators, -value, value))

doc_len <- tokens |> count(review_id, name = "n_words")
sent <- scored |>
  group_by(review_id) |>
  summarise(net = sum(value), n_sent = n(), .groups = "drop") |>
  right_join(doc_len, by = "review_id") |>
  mutate(net = coalesce(net, 0), n_sent = coalesce(n_sent, 0L),
         score = net / pmax(n_sent, 1)) |>   # -1 (all negative) .. +1 (all positive)
  inner_join(reviews |> select(review_id, rating, verified_purchase), by = "review_id")

rho <- cor(sent$score, sent$rating, method = "spearman")
mismatch_5 <- mean(sent$score[sent$rating == 5] < 0)
mismatch_1 <- mean(sent$score[sent$rating == 1] > 0)
by_star <- sent |> group_by(rating) |>
  summarise(n = n(), mean_score = mean(score), median_score = median(score),
            pct_negative_text = mean(score < 0), .groups = "drop")
write.csv(by_star, file.path(TAB_DIR, "text_sentiment_by_star.csv"), row.names = FALSE)
writeLines(jsonlite::toJSON(list(spearman_rho = rho, pct_5star_negative_text = mismatch_5,
                                 pct_1star_positive_text = mismatch_1,
                                 n_reviews = nrow(sent), n_tokens = nrow(tokens)),
                            auto_unbox = TRUE, pretty = TRUE),
           file.path(TAB_DIR, "text_sentiment_summary.json"))

p7 <- ggplot(sent, aes(factor(rating), score)) +
  geom_violin(fill = PAL["blue"], alpha = 0.15, colour = NA, scale = "width") +
  geom_boxplot(width = 0.18, outlier.shape = NA, colour = INK, fill = "white", linewidth = 0.4) +
  stat_summary(fun = mean, geom = "point", colour = PAL["orange"], size = 2.6) +
  geom_hline(yintercept = 0, colour = INK2, linetype = "dashed", linewidth = 0.3) +
  labs(title = "Review text sentiment rises with the star rating, but not perfectly",
       subtitle = sprintf(paste0("Bing lexicon score per review (n = %s, 20k per star). Spearman rho = %.2f.\n",
                                 "%.0f%% of 5-star reviews read negative; %.0f%% of 1-star read positive."),
                          format(nrow(sent), big.mark = ","), rho, 100 * mismatch_5, 100 * mismatch_1),
       x = "Star rating", y = "Sentiment score (-1 to +1)",
       caption = paste(SOURCE_CAPTION, "| orange dot = mean, box = median and IQR")) +
  theme_pub()
save_fig(p7, "fig07_sentiment_vs_rating", 9, 5)

# ---- TF-IDF by star level ------------------------------------------------------
custom_stop <- c("game", "games", "play", "playing", "played", "br", "it's", "i'm", "i've")
tfidf <- tokens |>
  filter(rating %in% c(1, 3, 5)) |>
  anti_join(stop_words, by = "word") |>
  filter(!word %in% custom_stop, nchar(word) > 2) |>
  count(rating, word) |>
  filter(n >= 30) |>
  bind_tf_idf(word, rating, n)
top_words <- tfidf |>
  group_by(rating) |> slice_max(tf_idf, n = 10, with_ties = FALSE) |> ungroup() |>
  mutate(star = factor(paste(rating, "star"), levels = c("1 star", "3 star", "5 star")),
         word = reorder_within(word, tf_idf, star))
write.csv(top_words |> mutate(word = sub("___.*", "", word)),
          file.path(TAB_DIR, "text_tfidf_top_words.csv"), row.names = FALSE)

p8 <- ggplot(top_words, aes(tf_idf, word)) +
  geom_col(fill = PAL["blue"], width = 0.65) +
  facet_wrap(~star, scales = "free") +
  scale_y_reordered() +
  scale_x_continuous(labels = label_number(scale = 1e4, accuracy = 1), n.breaks = 3) +
  labs(title = "What each rating level talks about (TF-IDF)",
       subtitle = "Words most specific to each star level (stop words removed). 1-star: refunds, defects, DRM.\n3-star: hedging ('hoped', 'meh'). 5-star: praise, including Spanish-language reviews ('excelente', 'calidad').",
       x = "TF-IDF (x 10,000)", y = NULL, caption = SOURCE_CAPTION) +
  theme_pub() + theme(panel.grid.major.y = element_blank())
save_fig(p8, "fig08_tfidf_words", 10, 5)

message(sprintf("Text mining done: rho = %.3f", rho))
