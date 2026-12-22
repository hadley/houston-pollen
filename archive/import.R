source("yearly.R")

normalize <- function(x) tolower(gsub("[[:space:]]", "", x))

labels <- read.csv("archive/labels.csv")
sources <- read.csv("archive/sources.csv")
stopifnot(
  !anyDuplicated(normalize(labels$label)),
  all(labels$type %in% read.csv("categories.csv")$type),
  !anyDuplicated(sources[c("month", "kind")])
)

parse_sheet <- function(x, month, kind) {
  header <- grep("^date:?$", tolower(x[, 1]))[1]
  x <- x[header:nrow(x), ]
  if (kind == "mold") x <- t(x)

  headers <- normalize(x[1, ])
  x <- x[grep("^[0-9]{1,2}$", x[, 1]), , drop = FALSE]
  date <- as.Date(sprintf("%s-%02d", month, as.integer(x[, 1])), "%Y-%m-%d")
  status <- grep("^tech|^analyst", headers)
  total <- which(headers == if (kind == "mold") "total" else "pollentotal")
  stopifnot(length(status) == 1, length(total) == 1)

  # Ignore subtotals, the second date axis, and notes below the analyst.
  skip <- c("date", "date:", "treetotal", "tree&grasstotal", "weedtotal")
  cols <- which(seq_along(headers) < total & !is.na(headers) & !headers %in% skip)
  type <- labels$type[match(headers[cols], normalize(labels$label))]
  stopifnot(!anyNA(type), !anyDuplicated(type))

  # Even a weekend with no observations can have a formula total of zero.
  # Only interpret blanks as zero when numeric detail verifies the daily total.
  cells <- x[, cols, drop = FALSE]
  number <- !is.na(cells) & grepl("^[0-9]+$", cells)
  valid <- rowSums(!is.na(cells) & !number) == 0 & rowSums(number) > 0
  cells[!number] <- "0"
  counts <- matrix(as.integer(cells), nrow(cells))
  reported <- x[, total]
  reported[!grepl("^[0-9]+$", reported)] <- NA
  excluded <- c("H", "HOLIDAY", "NC", "W", "WEEKEND", "PC", "PROJECTED COUNT")
  keep <- which(
    valid & rowSums(counts) == as.integer(reported) &
      !is.na(date) & as.integer(format(date, "%u")) <= 5 &
      !toupper(x[, status]) %in% excluded
  )
  stopifnot(!anyDuplicated(date[keep]))
  data.frame(
    date = rep(date[keep], each = length(type)),
    type = rep(type, times = length(keep)),
    count = as.vector(t(counts[keep, , drop = FALSE]))
  )
}

read_archive <- function(cache) {
  read_month <- function(month, kind, url) {
    path <- file.path(cache, basename(dirname(url)))
    if (!file.exists(path)) {
      Sys.sleep(0.25)
      download.file(url, path, mode = "wb", quiet = TRUE)
    }
    x <- readxl::read_excel(path, col_names = FALSE, col_types = "text", .name_repair = "minimal")
    parse_sheet(as.matrix(x), month, kind)
  }
  data <- do.call(rbind, Map(read_month, sources$month, sources$kind, sources$url))
  stopifnot(!anyDuplicated(data[c("date", "type")]))
  data
}

import_archive <- function(data) {
  years <- split(data, format(data$date, "%Y"))
  for (year in names(years)) {
    paths <- Sys.glob(sprintf("data/%s-*.parquet", year))
    daily <- do.call(rbind, lapply(paths, nanoparquet::read_parquet))
    reports <- combine_reports(years[[year]], daily)
    nanoparquet::write_parquet(reports, sprintf("data/collapsed/%s.parquet", year))
  }
}
