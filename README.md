# Houston pollen data

GitHub Actions saves daily reports from [Houston Health](https://www.houstonhealth.org/services/pollen-mold/) at the root of the [data branch](https://github.com/hadley/houston-pollen/tree/data). The yearly Parquet files in [`collapsed/`](https://github.com/hadley/houston-pollen/tree/data/collapsed) combine those reports with historical spreadsheet observations, which are stored only in the yearly files.

The [monthly spreadsheet archive](archive/) extends the daily series back to January 2, 2013. The types measured vary by date. An absent type is not a zero.

## Local setup

From a fresh clone of `main`, check out the data branch alongside the scripts and build the dashboard:

```sh
git worktree add -b data data origin/data
Rscript build-preview.R
```

Open `app/index.html` to view the dashboard. Use `git -C data pull --ff-only` to refresh the data independently of the code.
