# NYC Shelter Census: Spark Pipeline + Dashboard (DSAN 6000 Final Project)

Andrew Moy, Will Giebel

Turns the 4.06 GB synthetic NYC shelter intake log (`s3://dsan6000-final/nyc-shelters/intake_log.csv`)
into daily/monthly shelter-census summaries by household type, plus an interactive dashboard for shelter staff.

## Layout
- `src/` – PySpark jobs, run in order:
  - `01_ingest.py` raw CSV → bronze Parquet (drops photo column). `--source` takes a file, folder or glob: one multi-line CSV is read by one task, many files are read in parallel
  - `02_clean.py` typing + data-quality checks → silver Parquet partitioned by `intake_month`, `outputs/data_quality.csv`
  - `03_aggregate.py` daily intakes, exits, modeled nightly census, monthly / day-of-week summaries → `outputs/*.csv`
  - `06_daily_load.py --date YYYY-MM-DD` incremental load of one day (see below)
  - `transform.py` shared bronze → silver logic (used by 02 and 06); `split_daily.py` demo prep
  - `04_figures.py` static figures → `images/`
  - `05_dashboard.py` interactive dashboard → `dashboard.html`
- `index.qmd` – Quarto manuscript (final report); renders to `docs/` for GitHub Pages
- `data/` – raw/bronze/silver data (git-ignored). Set `DATA_ROOT=s3a://<bucket>/<prefix>` to use S3 on a multi-node cluster

## Run
```bash
# start the standalone cluster (see HW7); SPARK_MASTER overrides the default master URL
$SPARK_HOME/sbin/start-master.sh -h <private-ip>
$SPARK_HOME/sbin/start-worker.sh spark://<private-ip>:7077
mkdir -p data/raw && curl -o data/raw/intake_log.csv https://dsan6000-final.s3.amazonaws.com/nyc-shelters/intake_log.csv
for s in 01_ingest 02_clean 03_aggregate 04_figures 05_dashboard; do uv run python src/$s.py; done
quarto render   # writes docs/ (HTML + PDF)
```
Task and file counts are not fixed: `01` and `02` size them from the input bytes (~256 MB per task, `TARGET_FILE_BYTES` in `spark_session.py`) and the number of cores. At 4 GB each silver month is one file; a bigger month is split into more files.

## Daily incremental load
New intakes arrive one file per day in `data/raw/daily/intake_date=YYYY-MM-DD/`.
`06_daily_load.py` reads only that folder, skips intake IDs already in that month's
silver folder, appends the new rows to `silver/intakes.parquet/intake_month=YYYY-MM/`,
and updates `outputs/daily_by_group.csv` with
`census(d) = census(d-1) + intake(d) - exit(d)`. It never re-reads the full history.
Running the same day again writes nothing.

```bash
# demo: build up to Nov 5, then load each later day one at a time
uv run python src/01_ingest.py --until 2026-11-05
uv run python src/02_clean.py && uv run python src/03_aggregate.py
uv run python src/split_daily.py --after 2026-11-05
for d in $(ls data/raw/daily | sed -n 's/^intake_date=//p'); do uv run python src/06_daily_load.py --date $d; done
uv run python src/05_dashboard.py
```
The result is identical to the full build. The daily load updates only `daily_by_group`;
re-run `03_aggregate.py` to refresh the monthly, day-of-week and mix tables.
