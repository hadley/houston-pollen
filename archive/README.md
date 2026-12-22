# Houston Health spreadsheet archive

Houston Health's [monthly archive](https://www.houstonhealth.org/services/pollen-mold?page=66) contains daily observations, not just monthly summaries. Both `.xls` and `.xlsx` sheets have days in rows for pollen and columns for mold. Pollen includes a grass total. The sheets identify Burkard counts; the [daily reports](https://www.houstonhealth.org/services/pollen-mold/houston-pollen-mold-count-wednesday-december-22026) specify pollen grains and mold spores per cubic meter of air. The overlapping counts support using those units without conversion.

[sources.csv](sources.csv) lists each reviewed workbook by month and kind. `imported_days` lists the day numbers contributed by that URL; an empty field means comparison only. [labels.csv](labels.csv) maps headers to report types, ignoring case and whitespace. Historical types without a direct equivalent retain separate entries in [categories.csv](../categories.csv). Category totals therefore cover different sets of types over time.

## Coverage and checks

The December 2026 backfill added 2,596 dates from January 2013 through November 2026, including 42 gaps after the scrape started on August 7, 2023. Of these, 2,210 have both sheets, 319 only mold and 67 only pollen. All 765 existing daily files took precedence, including missing values and absent grass rows.

For November 2026, 15 dates overlapped and November 2 and 3 were new. Of 735 shared type counts, 733 matched. On November 4 the sheet assigns 58 to sage and the daily report assigns it to ragweed. Of 444 blank detail cells, 443 corresponded to daily zeros. Across 751 overlapping dates, 36,080 counts agreed, 255 differed and 9 were missing in the scrape.

The importer checks pollen and mold independently. It keeps weekdays with numeric observations whose sum matches the reported daily total, excluding holidays, no-count markers and projected counts. It preserves explicit zeros and treats blank cells as zero only within a verified row. A formula total of zero with no observations is insufficient. Missing columns, invalid dates, nonnumeric annotations and missing or conflicting totals leave gaps rather than adding zeros. For example, the June 9, 2026 mold details sum to 5,915, not 5,917.

The listing has no August 2015 mold workbook. The links for [May 2017 pollen](https://www.houstonhealth.org/media/8686/download?inline) and [October 2017 mold](https://www.houstonhealth.org/media/8671/download?inline) contain March and November data respectively and were excluded. Duplicate May 2024 listings had identical files. May and September 2018 pollen use the listing and filename because the internal month and year fields are empty.

## Reproducing the import

From the repository root, with `readxl` installed, use an existing directory outside the repository for the workbook cache:

```r
source("archive/import.R")
archive <- read_archive("/path/to/cache")
import_archive(archive)
```

The import writes only yearly files in `data/collapsed/` on the [data branch](../README.md#local-setup). Both the import and scheduled rebuilds prefer the complete daily report whenever one exists. Run `Rscript archive/test.R` to check the parser and merge without network access.
