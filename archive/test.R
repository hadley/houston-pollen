source("archive/import.R")

pollen <- rbind(
  c("Date", "Ash", "Grass Total", "Pollen Total", "Tech"),
  c("1", NA, NA, "0", "RP"),
  c("2", "4", NA, "4", "RP"),
  c("3", "0", "6", "6", "RP"),
  c("4", "2", "2", "2", "RP"),
  c("5", "2", NA, "2", "NC"),
  c("6", "2", NA, "2", "W"),
  c("9", "2", "?", "2", "RP"),
  c("Total", "4", "6", "10", NA)
)
x <- parse_sheet(pollen, "2024-01", "pollen")
stopifnot(
  identical(x$date, as.Date(rep(c("2024-01-02", "2024-01-03"), each = 2))),
  identical(x$type, rep(c("Fraxinus (Ash)", "Grass pollen"), 2)),
  identical(x$count, c(4L, 0L, 0L, 6L))
)

mold <- rbind(
  c("Date:", "1", "2", "3"),
  c("Ascomycetes", NA, "5", "0"),
  c("Total", "0", "5", "0"),
  c("Analyst", "H", "RP", "RP")
)
x <- parse_sheet(mold, "2024-01", "mold")
stopifnot(
  identical(x$type, rep("Ascospores", 2)),
  identical(x$count, c(5L, 0L))
)

daily <- data.frame(date = as.Date("2024-01-02"), type = "Algae", count = 7L)
combined <- combine_reports(x, daily)
stopifnot(
  identical(combine_reports(x, NULL), x),
  identical(combined$date, x$date),
  identical(combined$type, c("Algae", "Ascospores")),
  identical(combined$count, c(7L, 0L))
)
