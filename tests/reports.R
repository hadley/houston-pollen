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
stopifnot(
  identical(urls[["2026-12-21"]], paste0(host, "/root")),
  identical(urls[["2026-12-15"]], paste0(host, "/spore")),
  identical(urls[["2026-12-02"]], paste0(host, "/services/pollen-mold/nested")),
  identical(html_text(report_items(urls[["2026-12-03"]], read_page)), "Oak: 1"),
  is.null(report_items(urls[["2026-12-18"]], read_page))
)
