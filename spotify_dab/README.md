# spotify_dab

End-to-end Spotify medallion pipeline on Azure + Databricks, packaged as a
Declarative Automation Bundle (DAB).

```
Azure SQL --(ADF)--> ADLS bronze (parquet) --(Auto Loader)--> silver (Delta) --(SDP)--> gold (star schema)
```

## Layers

| Layer  | Location | Built by |
| ------ | -------- | -------- |
| Bronze | `abfss://bronze@spotifydatalake1.dfs.core.windows.net/<DimUser,DimArtist,DimTrack,DimDate,FactStream>` | Azure Data Factory (outside this repo) |
| Silver | `spotifycat.silver.*` (external Delta, `abfss://silver@spotifydatalake1.dfs.core.windows.net/<table>/data`) | `src/silver/silver_Dimensions` notebook (Auto Loader, `availableNow`) |
| Gold   | `spotifycat.gold.*` | `spotify_gold_pipeline` (Lakeflow Spark Declarative Pipeline) |

Gold tables:

* `dimuser`, `dimartist`, `dimtrack` - SCD Type 2 (history via `__START_AT` / `__END_AT`, sequenced by `updated_at`)
* `dimdate` - SCD Type 1 on `date_key`
* `factstream` - SCD Type 1 on `stream_id`

## Repository layout

```
databricks.yml                         # bundle config: variables + dev/prod targets
resources/
  spotify_gold.pipeline.yml            # gold SDP pipeline
  spotify_medallion.job.yml            # job: silver notebook -> gold pipeline
src/
  silver/silver_Dimensions             # bronze -> silver notebook
  gold/dlt/transformations/*.py        # gold pipeline source (one file per table)
  gold/dlt/explorations/               # ad-hoc exploration notebook (not deployed as a task)
utils/transformation.py                # shared helpers (reusable.dropColumns)
Jinja/jinja_notebook                   # Jinja-templated dynamic SQL demo
```

## Prerequisites

* Unity Catalog catalog `spotifycat` with schemas `silver` and `gold`.
* External locations / storage credentials granting access to the `bronze`, `silver` and `gold`
  containers of the `spotifydatalake1` storage account. No keys or secrets are stored in this repo.
* Databricks CLI v0.218+ authenticated to the workspace (`databricks auth login --host <workspace-url>`).

## Usage

```bash
databricks bundle validate --strict -t dev
databricks bundle deploy -t dev
databricks bundle run spotify_medallion_job -t dev

# production
databricks bundle deploy -t prod
```

* `dev` (default): development mode - resources are prefixed `[dev <user>]`, schedules paused.
* `prod`: production mode. The job schedule (daily 06:00 UTC) ships `PAUSED`; set
  `pause_status: UNPAUSED` in `resources/spotify_medallion.job.yml` to enable it.

### Note on the existing gold pipeline

A pipeline named `spotify_gold_pipeline` already exists in the workspace (created outside the bundle)
and owns the `spotifycat.gold.*` tables. A table can only be managed by one pipeline, so before the
first deploy either bind the existing pipeline to the bundle:

```bash
databricks bundle deployment bind spotify_gold_pipeline <existing-pipeline-id> -t prod --auto-approve
```

or delete the old pipeline. For an isolated `dev` target, point `gold_schema` at a separate schema
(for example `gold_dev`) under `targets.dev.variables` in `databricks.yml`.
