# NYC Shelter Census: Spark Pipeline + Dashboard (DSAN 6000 Final Project)

Andrew Moy, Will Giebel

Turns the 4.06 GB synthetic NYC shelter intake log (`s3://dsan6000-final/nyc-shelters/intake_log.csv`)
into daily/monthly shelter-census summaries by household type, plus an interactive dashboard for shelter staff.

## Layout
- `src/` – PySpark jobs, run in order:
  - `01_ingest.py` raw CSV → bronze Parquet (drops photo column)
  - `02_clean.py` typing + data-quality checks → silver Parquet, `outputs/data_quality.csv`
  - `03_aggregate.py` daily intakes, modeled nightly census, monthly / day-of-week summaries → `outputs/*.csv`
  - `04_figures.py` static figures → `images/`
  - `05_dashboard.py` interactive dashboard → `dashboard.html`
- `index.qmd` – Quarto manuscript (final report); renders to `docs/` for GitHub Pages
- `data/` – raw/bronze/silver data (git-ignored)

## Run
```bash
# start the standalone cluster (see HW7); SPARK_MASTER overrides the default master URL
$SPARK_HOME/sbin/start-master.sh -h <private-ip>
$SPARK_HOME/sbin/start-worker.sh spark://<private-ip>:7077
mkdir -p data/raw && curl -o data/raw/intake_log.csv https://dsan6000-final.s3.amazonaws.com/nyc-shelters/intake_log.csv
for s in 01_ingest 02_clean 03_aggregate 04_figures 05_dashboard; do uv run python src/$s.py; done
quarto render   # writes docs/ (HTML + PDF)
```
