# Houston pollen

Run R scripts from the repository root. `DESCRIPTION` lists dependencies, including `gha` from GitHub. `readxl` is only needed for workbook imports.

## Code and data

`main` holds the scripts, metadata and dashboard. The separate `data` branch is checked out in the ignored `data/` directory. See README.md for setup. Check `git status` and `git -C data status` separately. Never add the nested checkout to `main`.

## Pipeline

`.github/workflows/scrape.yaml` runs on weekday schedules, pushes to `main` and manual dispatch. It serializes runs to avoid concurrent data updates.

1. `scrape.R` uses `reports.R` to find and parse Houston Health reports. It retries recent weekdays in Houston time and writes `data/YYYY-MM-DD.parquet`.
2. `collapse.R` compares daily paths with `data/to_collapse.rds` and updates changed years in `data/collapsed/YYYY.parquet`. Editing a daily file in place won't trigger a rebuild. The workflow commits data changes on the `data` branch.
3. `build-preview.R` combines yearly files with `categories.csv` and `thresholds.csv` to generate `app/data.js` for `app/index.html`. Don't edit or commit the generated file. GitHub Pages serves `app/` from the default-branch workflow.

The yearly files are the only stored copy of historical workbook observations. Never rebuild them from daily files alone. `yearly.R` gives a scraped report precedence over the entire workbook day. Missing types aren't zeros. See archive/README.md for the manual backfill procedure.

## Offline checks

Run `Rscript tests/reports.R` and `Rscript archive/test.R` for parser and merge coverage. With the data checkout present, run `Rscript build-preview.R` to validate categories, thresholds and unique date/type pairs and refresh the local dashboard.
