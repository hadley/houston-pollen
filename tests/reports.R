library(clock)
library(rvest)
library(stringr)
source("reports.R")

host <- "https://www.houstonhealth.org"
pages <- list()
pages[[paste0(host, "/services/pollen-mold/")]] <- '
  <div class="views-field-title">
    <a href="/root">Houston Pollen and Mold Count-Monday, December 21,2026</a>
    <a href="/spore">Houston Pollen and Mold Spore Count-Tuesday December 15,2026</a>
  </div>
  <a rel="next" href="?page=1">Next</a>'
pages[[paste0(host, "/services/pollen-mold/?page=1")]] <- '
  <div class="views-field-title">
    <a href="/node/1">Thursday, December 3,2026</a>
    <a href="/node/2">Thursday, December 3,2026</a>
    <a href="nested">Wednesday, December 2, 2026</a>
  </div>'
pages[[paste0(host, "/node/1")]] <- "<html></html>"
pages[[paste0(host, "/node/2")]] <- '<ul class="coh-style-multi-column-two-column"><li>Oak: 1</li></ul>'
read_page <- function(url) read_html(pages[[url]])

urls <- report_urls(as.Date("2026-12-01"), read_page)
date <- as.Date("2026-12-03")
report <- report_counts(urls[["2026-12-03"]], date, read_page)
stopifnot(
  identical(urls[["2026-12-21"]], paste0(host, "/root")),
  identical(urls[["2026-12-15"]], paste0(host, "/spore")),
  identical(urls[["2026-12-02"]], paste0(host, "/services/pollen-mold/nested")),
  identical(report, data.frame(date, type = c("Oak", "Grass pollen"), count = c(1L, NA_integer_))),
  is.null(report_counts(urls[["2026-12-18"]], as.Date("2026-12-18"), read_page))
)

grass <- function(summary) {
  page <- read_html(paste0(
    '<p><strong>', summary, '</strong></p>',
    '<p>Grass pollen is measured per cubic meter of air.</p>',
    '<ul class="coh-style-multi-column-two-column"><li>Oak: 1</li></ul>'
  ))
  data <- report_counts("report", date, function(url) page)
  stopifnot(identical(data$type, c("Oak", "Grass pollen")), data$count[1] == 1L)
  data$count[2]
}

stopifnot(
  identical(grass("GRASS POLLEN<br>MEDIUM<br>12"), 12L),
  identical(grass("Grass pollen<br>Extremely heavy<br>1,234"), 1234L),
  identical(grass("GRASS POLLEN<br>NONE<br>0"), 0L),
  identical(grass("TREE POLLEN<br>LOW<br>4"), NA_integer_),
  identical(grass("GRASS POLLEN<br>NONE<br> "), NA_integer_),
  identical(grass("GRASS POLLEN<br>LOW<br>PROJECTED COUNT"), NA_integer_)
)
