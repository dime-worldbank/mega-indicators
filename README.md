# mega-indicators
A collection of notebooks to fetch and store indicator datasets

## Deployment

The jobs are defined as a [Databricks Asset Bundle](https://docs.databricks.com/dev-tools/bundles/)
(`databricks.yml` + `resources/`) and deployed with the Databricks CLI. All targets
(dev, staging, prod) are deployed *and* run as the `RPF-ADBSvc-PROD` service principal,
so deploys, resource ownership, and monitoring aren't tied to any one person's account.

### One-time setup: service-principal profile

Ask a workspace admin for an OAuth secret for the service principal, then add this
profile to `~/.databrickscfg`:

```ini
[RPF-ADBSvc-PROD]
host          = <workspace url>
client_id     = <service principal application id>
client_secret = <oauth secret from the admin>
auth_type     = oauth-m2m
```

### Deploying

```bash
# lint the bundle
databricks bundle validate -t staging -p RPF-ADBSvc-PROD

# deploy your current working tree as [staging] copies (schedules paused) and run one
databricks bundle deploy -t staging -p RPF-ADBSvc-PROD
databricks bundle run indicators_weekly -t staging -p RPF-ADBSvc-PROD
```

The same commands work with `-t dev` and `-t prod`. Each target writes to its own
schema *and* its own volume, isolated from prod's:

| Target | Schema | Volume | Purpose |
|---|---|---|---|
| `dev` | `prd_mega.indicator_dev` | `vboost4_dev` | Testing work-in-progress branches |
| `staging` | `prd_mega.indicator_staging` | `vboost4_staging` | Pre-prod validation (paused schedules) |
| `prod` | `prd_mega.indicator` | `vboost4` | The real thing (live schedules + failure emails) |


Prod is bound to the existing jobs (no duplicates) and deploys to the team's
`/Workspace/Repos/boostprocessed` folder, with `CAN_MANAGE` granted to the
`ITSDA-LKHS-DAP-PROD-boostprocessed` group. The GDL token is read from the existing
`DIMEBOOSTKEYVAULT` secret scope — no setup needed.

## Contributing

To add more indicators, please open a pull request after you've tested your code in Databricks.

- See [gdp.py](gdp.py) for World Bank API series through `utils.py`'s `wbgapi_fetch`, and
  [consumer_price_index.py](consumer_price_index.py) for IMF World Economic Outlook data through
  `utils.py`'s `imf_weo_fetch`: one request for every economy, projections flagged (`is_projection`) by the WEO's
  latest-actual-year attribute.
- See [global_data_lab_hdi_extract.py](human_development/global_data_lab_hdi_extract.py) for a source that needs an API token (`GDL_API_TOKEN`: the `DIMEBOOSTKEYVAULT` secret on Databricks, the environment variable of the same name otherwise; get one at [globaldatalab.org](https://globaldatalab.org)).
- If your source is a single external site (a national stats agency, etc.) rather than a
  well-established API, fetch it through `utils.py`'s `versioned_dataframe`/`fetch_raw`
  instead of calling `requests`/`pd.read_csv` directly — it caches the parsed result as a
  Delta table, so a temporarily unreachable source serves last-known-good data instead of
  failing the pipeline. See [pry_subnational_population.py](population/PRY/pry_subnational_population.py)
  for a CSV example and [alb_subnational_population.py](population/ALB/alb_subnational_population.py)
  for Excel (`parse=`).
- For an API, call `utils.py`'s `http_get` rather than `requests.get`: it retries connection
  errors, timeouts, responses cut short and 429/5xx answers with a backoff, which these
  sources produce now and then.
- Read and write tables through `utils.py`'s `read_table` / `write_table` (and
  `table_exists`, `get_secret`), never `spark.table` / `saveAsTable` / `dbutils` directly: on
  Databricks they are Delta tables in `INDICATOR_SCHEMA`, off it CSVs under `DATA_ROOT`, so the
  same notebook runs in both. A test fails if a notebook calls spark or dbutils.

## Running without Databricks

The notebooks also run as plain Python, with each table stored as a CSV at
`$DATA_ROOT/<catalog>/<schema>/<table>.csv` instead of a Delta table, so
`./data/prd_mega/indicator/gdp.csv` mirrors `prd_mega.indicator.gdp`. This is how a
counterpart without a Databricks workspace (e.g. Togo) refreshes the indicator tables.

```bash
pip install -r requirements.txt   # Python 3.10 or newer

export DATA_ROOT=./data        # tables land under ./data/prd_mega/indicator/
export GDL_API_TOKEN=...       # the Global Data Lab notebooks need it; get one at https://globaldatalab.org
export COUNTRY_NAME=Togo       # optional: keep only this country's rows in every table written
# export BUNDLE_TARGET=dev     # optional: mirror the indicator_dev schema instead
# export ember_energy_key=...  # only for energy/energy_generation_consumption.py, which the runner does not include

python local_runner.py           # the notebooks in NOTEBOOKS, in order
python local_runner.py gdp.py    # one notebook
python local_runner.py --from health/sdg_health.py   # resume: that notebook and the ones after it
```

The notebooks are plain Python files; the `# MAGIC %run` cells that load `config`, `utils`
and `geo/admin1_harmonization` on Databricks are comments elsewhere, so `local_runner.py`
imports those itself and runs the notebook with their names in scope.
Any other `%run` is a comment too, so a notebook that needs another helper imports it
under a guard, as `government_revenue_expenditure.py` does for `imf_sdmx`.

What runs, in which order, and how `--from` and `COUNTRY_NAME` are handled is described
in [local_runner.py](local_runner.py) itself. The pieces that make this work:

- [config.py](config.py) detects the runtime. On Databricks it resolves the schema
  from the `bundle_target` widget as before; otherwise it reads `DATA_ROOT` (required),
  `BUNDLE_TARGET` (default `prod`) and `COUNTRY_NAME` (optional: `write_table` then keeps
  only that country's rows of any table with a `country_name` column).
- [utils.py](utils.py) provides `read_table`, `write_table`, `table_exists` and
  `versioned_dataframe`, which use Delta tables on Databricks and CSVs locally. A table
  name is either bare (`gdp`, qualified with `INDICATOR_SCHEMA`) or `catalog.schema.table`.
- Job widgets such as `census_population_update_version` are read from the environment
  variable of the same name (`census_population_update_version=true`), and so are
  secrets: `get_secret("DIMEBOOSTKEYVAULT", "GDL_API_TOKEN")` reads `GDL_API_TOKEN` and
  `get_secret("DIMEBOOSTKEYVAULT", "ember_energy_key")` reads `ember_energy_key`. A
  notebook that needs a secret stops with a message naming the variable when it is unset.
- Any country's population notebook under `population/<ISO3>/` also runs on its own
  (`COUNTRY_NAME` unset, or set to that country), after `population/wb_subnational_population_extract.py`
  for the ones that read the World Bank subnational database and
  `population/global_data_lab_subnational_population.py` (needs `GDL_API_TOKEN`) for Congo DR and Liberia,
  and `population/MDA/mda_subnational_population_extract.py` for Moldova.
- Files a notebook would write to the Unity Catalog volume (downloaded GeoJSON, PDFs)
  go under `$DATA_ROOT/raw_data/`.

Tests for the local runtime live in [tests/](tests/) and run offline: `pytest -v`.

### Tables in PostgreSQL

With `DB_BACKEND=postgres` the same helpers keep the tables in a PostgreSQL database
instead of CSVs, in the layout the dashboard reads with its own `DB_BACKEND=postgres`:
`prd_mega.indicator.gdp` is table `gdp` in schema `indicator` of a database named
`prd_mega`. `DATA_ROOT` is still required, for the files kept outside tables.

```bash
pip install "psycopg[binary]"

export DB_BACKEND=postgres
export POSTGRES_DSN=postgresql://user:password@host:5432/prd_mega
python local_runner.py
```

- The role in `POSTGRES_DSN` must be allowed to create schemas and tables in the
  database; the dashboard's read-only role is not enough.
- Table names are lowercased, as in Unity Catalog; column names are kept as written.
- A write replaces the table in one transaction.
- The dashboard caches query results, so clear its cache after a refresh, or it keeps
  showing the previous figures.
- The required inputs below then go in the database instead of CSV files, as tables of
  the same name in the `indicator` schema, e.g. loaded with `write_table`.
- [postgres_tables.py](postgres_tables.py) has the PostgreSQL code; mega-boost keeps an
  identical copy for the Togo BOOST scripts.
- [tests/test_postgres_tables.py](tests/test_postgres_tables.py) runs against a test
  database named `prd_mega` given in `TEST_POSTGRES_DSN`, and is skipped without one.

### Required inputs

The PEFA scores cannot be fetched from an API. Before running, put the two tables in the table store
as CSV files named after the table, at `$DATA_ROOT/prd_mega/indicator/<table>.csv`;
with `DATA_ROOT=./data` that is `./data/prd_mega/indicator/pefa_2016_bronze.csv`. Nulls may be
blank or `null`.

| Table | Where it comes from | Columns |
|---|---|---|
| `pefa_2016_bronze` | [pefa.org](https://www.pefa.org/assessments/batch-downloads), Assessments, Batch downloads: Framework "2016 Framework", Country Togo, Type National, Status Final, Download. Save as CSV with the header as downloaded. | `Country`, `Year`, `Framework`, `PI-01` to `PI-31`; other columns are ignored |
| `pefa_2011_bronze` | Same, with Framework "2011 Framework". | `Country`, `Year`, `Framework`, `PI-01` to `PI-28` |
