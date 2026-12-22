types <- read.csv("categories.csv")
thresholds <- read.csv("thresholds.csv")
paths <- Sys.glob("data/collapsed/*.parquet")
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
  # Omit unmeasured types but retain explicit missing values as JSON null.
  counts <- setNames(as.list(day$count), day$id - 1L)
  # The set of measured types varies between historical workbooks.
  groups <- factor(types$category[day$id], levels = categories)
  totals <- vapply(split(day$count, groups), function(x) {
    if (length(x)) sum(x) else NA_real_
  }, numeric(1))
  # [date, category totals, severity labels, counts keyed by zero-based type index]
  list(format(day$date[1]), unname(totals), unname(Map(rating, totals, categories)), counts)
})

app_data <- list(categories = categories, types = types, days = unname(days))
writeLines(
  paste0("window.DATA = ", jsonlite::toJSON(app_data, auto_unbox = TRUE, na = "null"), ";"),
  "app/data.js"
)
