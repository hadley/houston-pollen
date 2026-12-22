combine_reports <- function(archive, daily) {
  # A scraped report replaces the entire workbook day, not just matching types.
  if (!is.null(daily)) {
    archive <- archive[!archive$date %in% daily$date, ]
    archive <- rbind(archive, daily)
  }
  archive[order(archive$date), ]
}
