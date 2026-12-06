# AI-assisted (Claude Code, Anthropic), 2026-12-06
# Shared ggplot2 theme, palette and helpers so every figure looks the same.

suppressPackageStartupMessages({
  library(ggplot2)
  library(dplyr)
  library(scales)
})

# Project root = two levels up from this file (works with Rscript and source()).
find_root <- function() {
  args <- commandArgs(trailingOnly = FALSE)
  f <- sub("^--file=", "", args[grep("^--file=", args)])
  if (length(f) == 1) return(normalizePath(file.path(dirname(f), "..", "..")))
  if (file.exists("src/r/theme.R")) return(normalizePath("."))
  normalizePath(file.path("..", ".."))
}
ROOT    <- find_root()
FIG_DIR <- file.path(ROOT, "outputs", "figures")
TAB_DIR <- file.path(ROOT, "outputs", "tables")
DB_PATH <- file.path(ROOT, "data", "processed", "recsys.db")
dir.create(FIG_DIR, showWarnings = FALSE, recursive = TRUE)
dir.create(TAB_DIR, showWarnings = FALSE, recursive = TRUE)

# Categorical palette, fixed order (validated colour-blind-safe order).
PAL <- c(blue = "#257de0", orange = "#f47230", aqua = "#00b894",
         yellow = "#f2a600", magenta = "#ee7fac", green = "#008a17",
         violet = "#6a4ce2", red = "#ec4647")
INK  <- "#191919"
INK2 <- "#666666"
GRID <- "#e6e6e6"

theme_pub <- function(base = 11) {
  theme_minimal(base_size = base) %+replace%
    theme(
      text             = element_text(colour = INK),
      plot.title       = element_text(face = "bold", size = base + 3, hjust = 0,
                                      margin = margin(b = 4)),
      plot.subtitle    = element_text(colour = INK2, hjust = 0, margin = margin(b = 10)),
      plot.caption     = element_text(colour = INK2, size = base - 2, hjust = 0,
                                      margin = margin(t = 8)),
      plot.title.position   = "plot",
      plot.caption.position = "plot",
      axis.text        = element_text(colour = INK2),
      axis.title       = element_text(colour = INK2),
      panel.grid.major = element_line(colour = GRID, linewidth = 0.3),
      panel.grid.minor = element_blank(),
      legend.position  = "top",
      legend.justification = "left",
      legend.title     = element_text(colour = INK2),
      strip.text       = element_text(face = "bold", hjust = 0, colour = INK),
      plot.background  = element_rect(fill = "white", colour = NA),
      plot.margin      = margin(12, 16, 12, 12)
    )
}

save_fig <- function(p, name, w = 8, h = 5) {
  path <- file.path(FIG_DIR, paste0(name, ".png"))
  ggsave(path, p, width = w, height = h, dpi = 300, bg = "white")
  message("  saved outputs/figures/", name, ".png")
  invisible(path)
}

need <- function(path, hint) {
  if (!file.exists(path)) stop("Missing ", path, ". ", hint, call. = FALSE)
}

SOURCE_CAPTION <- "Source: Amazon Reviews 2023, Video Games (McAuley Lab, UCSD)"
