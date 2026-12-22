library(clock)
library(gha)
library(nanoparquet)
library(httr2)
library(rvest)
library(stringr)
source("reports.R")

# Figure out which days to download --------------------------------------------
# Retry the last week, extending the window after longer outages.
today <- date_today("America/Chicago")
done <- Sys.glob("data/*.parquet") |> basename() |> tools::file_path_sans_ext()
start <- today - 7
if (length(done)) start <- min(start, as.Date(max(done)) + 1)
dates <- date_seq(start, to = today - 1, by = 1)
# Only on weekdays
dates <- dates[as_weekday(dates) %in% c("Mon", "Tue", "Wed", "Thu", "Fri")]

holidays <- c("2024-01-01", "2024-05-17")
todo <- dates[!dates %in% c(done, holidays)]
gha_notice("{length(todo)} dates to process")

# Parse and save it ------------------------------------------------------------

if (length(todo)) urls <- report_urls(min(todo))
for (date in as.list(todo)) {
  li <- report_items(urls[[as.character(date)]])
  if (is.null(li)) {
    gha_warning("No pollen report found for {date}")
    next
  }
  gha_notice("Found {length(li)} bullets", title = "Parsing")

  pieces <- str_split_fixed(html_text(li), ":\\s*", 2)
  df <- data.frame(
    date = date,
    type = pieces[, 1],
    count = as.integer(str_replace(pieces[, 2], ",", ""))
  )
  path <- file.path("data", paste0(date, ".parquet"))
  gha_notice("Writing {path}", title = "Parsing")
  nanoparquet::write_parquet(df, path)
  done <- c(done, as.character(date))
}

if (!any(dates[dates >= today - 7] %in% done)) {
  stop("No pollen reports in the last week")
}
gha_notice("🚀 Done!")
