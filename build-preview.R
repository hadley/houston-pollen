types <- read.csv("categories.csv")
thresholds <- read.csv("thresholds.csv")
paths <- Sys.glob("collapsed/*.parquet")
stopifnot(length(paths) > 0L)
data <- do.call(rbind, lapply(paths, nanoparquet::read_parquet))
data$id <- match(data$type, types$type)
stopifnot(!anyNA(data$id), !anyDuplicated(data[c("date", "id")]))

categories <- unique(types$category)
rating <- function(count, category) {
  if (is.na(count)) return(NA_character_)
  if (count == 0L) return("none")
  matches <- thresholds$category == category & thresholds$low <= count & count <= thresholds$high
  stopifnot(sum(matches) == 1L)
  thresholds$value[matches]
}

days <- lapply(split(data, format(data$date)), function(day) {
  counts <- day$count[match(seq_len(nrow(types)), day$id)]
  totals <- vapply(split(counts, factor(types$category, levels = categories)), sum, numeric(1))
  # [date, category totals, severity labels, counts in types order]
  list(format(day$date[1]), unname(totals), unname(Map(rating, totals, categories)), counts)
})

app_data <- list(categories = categories, types = types, days = unname(days))
writeLines(
  paste0("window.DATA = ", jsonlite::toJSON(app_data, auto_unbox = TRUE, na = "null"), ";"),
  "app/data.js"
)
