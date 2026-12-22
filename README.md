# Houston pollen data

GitHub Actions saves daily reports from [Houston Health](https://www.houstonhealth.org/services/pollen-mold/) in [`data/`](data/). The yearly Parquet files in [`collapsed/`](collapsed/) combine those reports with historical spreadsheet observations, which are stored only in the yearly files.

The [monthly spreadsheet archive](archive/) extends the daily series back to January 2, 2013. The types measured vary by date. An absent type is not a zero.
