read_report <- function(url) {
  request(url) |> req_perform() |> resp_body_html()
}

report_urls <- function(start, read_page = read_report) {
  url <- "https://www.houstonhealth.org/services/pollen-mold/"
  seen <- character()
  urls <- character()

  while (!url %in% seen) {
    seen <- c(seen, url)
    page <- read_page(url)
    links <- html_elements(page, ".views-field-title a[href]")
    # Some reports have opaque /node/ URLs. Use the observation date in the title.
    labels <- str_extract(html_text2(links), "[A-Za-z]+ \\d{1,2}, *\\d{4}")
    dates <- date_parse(labels, format = "%B %d, %Y")
    if (all(is.na(dates))) {
      stop("No dated pollen reports found at ", url)
    }

    hrefs <- xml2::url_absolute(html_attr(links, "href"), url)
    urls <- c(urls, setNames(hrefs, as.character(dates)))
    if (min(dates, na.rm = TRUE) <= start) break

    next_page <- html_element(page, "a[rel=next]") |> html_attr("href")
    if (is.na(next_page)) break
    url <- xml2::url_absolute(next_page, url)
  }
  split(unname(urls), names(urls))
}

report_items <- function(urls, read_page = read_report) {
  # A date can have multiple entries, including empty placeholders.
  for (url in urls) {
    page <- tryCatch(read_page(url), httr2_http_404 = function(cnd) NULL)
    if (is.null(page)) next
    items <- html_elements(page, ".coh-style-multi-column-two-column li")
    if (length(items)) return(items)
  }
  NULL
}
