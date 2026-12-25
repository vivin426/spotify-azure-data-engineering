# Spotify End-to-End Data Engineering Project (Azure + Databricks)

An end-to-end data engineering pipeline for Spotify-style music streaming data, built on **Azure** and **Databricks** with a **medallion architecture** (Bronze → Silver → Gold).

Data is ingested incrementally from Azure SQL Database into a data lake using Azure Data Factory, cleaned with Databricks Auto Loader, and modelled into a star schema with a Lakeflow Spark Declarative Pipeline (SCD Type 1 and Type 2). The Databricks side is packaged and deployed as a Declarative Automation Bundle.

> Built while following Ansh Lamba's Spotify end-to-end Azure project, then extended and documented by me (my own storage layout, Unity Catalog setup, SCD design, job orchestration, bundle with dev and prod targets, and debugging notes below).

---

## Architecture

```mermaid
flowchart LR
    A[(Azure SQL Database<br/>source tables, schema dbo)] -->|ADF incremental copy<br/>watermark + ForEach| B[ADLS Gen2<br/>bronze<br/>Parquet]
    B -->|Auto Loader<br/>clean + dedup| C[ADLS Gen2<br/>silver<br/>Delta tables]
    C -->|Declarative Pipeline<br/>AUTO CDC, SCD 1 / 2| D[ADLS Gen2<br/>gold<br/>star schema]
    D --> E[Unity Catalog<br/>spotifycat.gold.*]
    F[Logic App<br/>failure email] -.alert on failure.-> A
    G[Databricks Job<br/>silver notebook → gold pipeline] -.orchestrates.-> C
```

| Layer | Tool | What it holds |
| --- | --- | --- |
| Source | Azure SQL Database | 5 OLTP tables in schema `dbo` |
| Bronze | ADF → ADLS Gen2 (`bronze`) | Raw Parquet files, one folder per table, plus a `<Table>_cdc` watermark folder |
| Silver | Databricks Auto Loader → Delta (`silver`) | Cleaned, de-duplicated tables, registered in Unity Catalog as `spotifycat.silver.*` |
| Gold | Lakeflow Declarative Pipeline → Delta (`gold`) | Star schema in `spotifycat.gold.*`, with history on selected dimensions |

## Tech stack

Azure SQL Database · Azure Data Factory · ADLS Gen2 · Azure Logic Apps · Azure Databricks · Unity Catalog · Auto Loader · Lakeflow Spark Declarative Pipelines · Lakeflow Jobs · Declarative Automation Bundles · Delta Lake · PySpark · Jinja2 · GitHub

---

## Data model (star schema)

| Table | Type | Business key | Change column | Notes |
| --- | --- | --- | --- | --- |
| `DimUser` | Dimension | `user_id` | `updated_at` | name, country, subscription type |
| `DimArtist` | Dimension | `artist_id` | `updated_at` | name, genre, country |
| `DimTrack` | Dimension | `track_id` | `updated_at` | track, album, duration, derived `durationFlag` |
| `DimDate` | Dimension | `date_key` | `date` | calendar attributes |
| `FactStream` | Fact | `stream_id` | `stream_timestamp` | one row per listen |

Row counts after the full load: DimUser 500, DimArtist 500, DimTrack 500, DimDate 365, FactStream 1000 (same in silver and gold).

---

## 1. Bronze: incremental ingestion with Azure Data Factory

Two pipelines:

- **`IncrementalIngestion`** loads one table.
- **`incremental_loop`** runs it for all five tables with a sequential **ForEach**.

The load is incremental, using a **watermark** (high-water mark) pattern. Each table has a small `cdc.json` file in `bronze/<Table>_cdc/` holding the last loaded value.

1. **Lookup**: read the last watermark from `cdc.json`.
2. **Set Variable**: `@utcNow()` for a unique file name.
3. **Copy**: `SELECT * FROM <schema>.<table> WHERE <cdc_col> > '<last watermark>'` into `bronze/<table>/<table>_<timestamp>.parquet`. An optional `from_date` parameter forces a backfill.
4. **If Condition** (`@greater(activity('azureSQLToLake').output.dataRead, 0)`):
   - **True (new rows):** a **Script** activity gets `MAX(<cdc_col>)`, then a **Copy** writes it into `cdc.json` to advance the watermark.
   - **False (no new rows):** a **Delete** activity removes the empty Parquet file.
5. **Alerts** (Web activity): if the ForEach fails, POST to an Azure Logic App that sends a failure email.

Datasets and linked services are **parameterised** (container, folder, file), so one dataset serves every table.

| Table | Watermark column |
| --- | --- |
| DimUser, DimTrack, DimArtist | `updated_at` |
| DimDate | `date` |
| FactStream | `stream_timestamp` |

ADF is connected to Git (collaboration branch `main`, publish branch `adf_publish`), so the pipeline JSON is at the root of this repo.

## 2. Silver: Auto Loader notebook

`spotify_dab/src/silver/silver_Dimensions` reads each table's bronze Parquet files with **Auto Loader** (`cloudFiles`), transforms them, and writes **Delta** tables to the silver container, registered in Unity Catalog.

```python
df = (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", ".../<Table>/chekpoint")
        .option("schemaEvolutionMode", "addNewColumns")
        .load("abfss://bronze@<storage-account>.dfs.core.windows.net/<Table>"))

(df.writeStream.format("delta")
   .outputMode("append")
   .option("checkpointLocation", ".../<Table>/chekpoint")
   .trigger(availableNow=True)
   .option("path", ".../<Table>/data")
   .toTable("spotifycat.silver.<Table>")
   .awaitTermination())
```

- `trigger(availableNow=True)` processes everything available and stops, so reruns pick up only new files.
- Checkpoints make runs idempotent (no duplicates on rerun).
- `.awaitTermination()` makes the notebook wait for each stream, so the job's gold step never starts before silver finishes.

| Table | Transformations |
| --- | --- |
| DimUser | `user_name` uppercased, drop `_rescued_data`, dedupe on `user_id` |
| DimArtist | drop `_rescued_data`, dedupe on `artist_id` |
| DimTrack | `durationFlag` (`low` < 150 s, `medium` < 300 s, else `high`), hyphens in `track_name` replaced with spaces, drop `_rescued_data`, dedupe on `track_id` |
| DimDate | drop `_rescued_data`, dedupe on `date_key` |
| FactStream | drop `_rescued_data` |

A small helper class in `utils/` (`reusable.dropColumns`) is shared across the cells.

## 3. Jinja demo: metadata-driven SQL

`spotify_dab/Jinja/jinja_notebook` builds a SQL query from a list of table definitions (table, alias, columns, join condition) using a **Jinja2** template, then runs it with `spark.sql`. It joins `factstream`, `dimuser` and `dimtrack` (1000 rows).

## 4. Gold: Lakeflow Spark Declarative Pipeline

`spotify_gold_pipeline` (serverless, triggered) has one Python file per table in `spotify_dab/src/gold/dlt/transformations/`. Each one streams from silver and applies **AUTO CDC**:

```python
from pyspark import pipelines as dp

@dp.temporary_view(name="dimuser_stg")
def dimuser_stg():
    return spark.readStream.table("spotifycat.silver.dimuser")

dp.create_streaming_table(
    name="dimuser",
    expect_all_or_drop={"valid_user_id": "user_id IS NOT NULL"},
)

dp.create_auto_cdc_flow(
    target="dimuser",
    source="dimuser_stg",
    keys=["user_id"],
    sequence_by="updated_at",
    stored_as_scd_type=2,
)
```

| Gold table | Key | SCD type | Data-quality rule |
| --- | --- | --- | --- |
| `dimuser` | `user_id` | **2** (keeps history) | `user_id IS NOT NULL` |
| `dimartist` | `artist_id` | **2** | `artist_id IS NOT NULL` |
| `dimtrack` | `track_id` | **2** | `track_id IS NOT NULL` |
| `dimdate` | `date_key` | 1 (latest only) | `date_key IS NOT NULL` |
| `factstream` | `stream_id` | 1 | `stream_id IS NOT NULL` |

- **SCD Type 1** overwrites: one row per key, latest wins.
- **SCD Type 2** keeps history: each change adds a row, with `__START_AT` and `__END_AT` marking validity. The current row has `__END_AT IS NULL`.
- Rows failing an expectation are dropped.

> The SCD Type 2 history has not been exercised yet, because the source data has not changed since the first load. Testing it is a listed next step.

## 5. Orchestration and deployment (Databricks bundle)

The bundle `spotify_dab` declares everything as code (`databricks.yml`, `resources/*.yml`):

- **Job `spotify_medallion_job`:** task 1 runs the silver notebook, task 2 runs the gold pipeline (depends on task 1). The daily schedule is defined but **paused**.
- **Targets:** `dev` (development mode, prefixed names) and `prod` (production mode).
- **Variables:** `catalog` and `gold_schema`.

```bash
databricks bundle validate --strict -t prod
databricks bundle deploy -t prod
databricks bundle summary -t prod
```

A manually created pipeline was adopted into the bundle with `databricks bundle deployment bind` instead of creating a duplicate.

---

## Repository structure

```
.
├── factory/                  # ADF factory definition
├── linkedService/            # ADF connections (no credentials in the files)
├── dataset/                  # parameterised Parquet / JSON / SQL datasets
├── pipeline/
│   ├── IncrementalIngestion.json
│   └── incremental_loop.json
├── spotify_dab/              # Databricks Declarative Automation Bundle
│   ├── databricks.yml
│   ├── resources/            # pipeline + job definitions
│   ├── src/silver/           # Auto Loader notebook
│   ├── src/gold/dlt/         # declarative pipeline (one file per table)
│   ├── utils/                # shared helper
│   └── Jinja/                # metadata-driven SQL demo
├── screenshots/
└── README.md
```

## Screenshots

| | |
| --- | --- |
| ADF `incremental_loop` pipeline | ![ADF pipeline](screenshots/adf_incremental_loop.png) |
| ADF successful run | ![ADF run](screenshots/adf_pipeline_run_success.png) |
| Bronze container | ![Bronze](screenshots/bronze_container.png) |
| Silver tables in Unity Catalog | ![Silver](screenshots/silver_tables_catalog.png) |
| Gold tables in Unity Catalog | ![Gold](screenshots/gold_tables_catalog.png) |
| Gold pipeline graph | ![Gold pipeline](screenshots/gold_pipeline_graph.png) |
| Job run (silver → gold) | ![Job run](screenshots/databricks_job_run.png) |

---

## Problems I hit and how I fixed them

| Problem | Cause | Fix |
| --- | --- | --- |
| `Conversion failed when converting date` in the Copy source | `cdc.json` held a junk value instead of a date | Set it to `{"cdc": "1900-01-01"}` |
| `Unrecognized expression: dataRead` | `output,dataRead` instead of `output.dataRead` | Corrected the expression |
| `SqlFailedToConnect ... routing information` | Serverless SQL database was auto-paused | Rerun once it resumed |
| Lookup failed for a table | Missing `<Table>_cdc/cdc.json` and `empty.json` | Created the folders and files |
| Could not create Unity Catalog metastore | Wrong path format; region already had a metastore | Used `abfss://` URI and the existing metastore |
| `PERMISSION_DENIED` on bronze/silver | Missing grants on external locations and schema | Granted READ/WRITE FILES and schema privileges |
| `display()` on a stream never finished | Streaming display runs forever | Used batch `spark.read` for previews |
| Notebook import failed | `utils` helper was not in the exported notebooks | Recreated `utils/` at the project root |
| Bundle push to GitHub denied | Databricks GitHub App not installed on the repo | Installed the app |

## Lessons learned

- Watermark-based incremental loading and why each table needs its own watermark file.
- Parameterised ADF datasets and pipelines avoid copy-pasting per table.
- Unity Catalog: storage credential → external location → catalog/schema → grants.
- Auto Loader plus checkpoints give idempotent reruns; `availableNow` suits scheduled jobs.
- SCD Type 1 vs Type 2 with AUTO CDC and `sequence_by`.
- Infrastructure as code with bundles: targets, variables, binding existing resources.
- Never commit secrets. A URL with a `sig=` key counts as a secret.

## Possible improvements

- Test SCD Type 2 end to end: change a row in Azure SQL, rerun, check two versions in gold.
- Trigger the Databricks job from ADF (or a file-arrival trigger) for one orchestrated run.
- Unpause the schedule.
- Move the Logic App URL into Azure Key Vault.
- Add `withWatermark` to bound streaming dedup state.
- Move hard-coded storage paths into bundle variables.
- Use a separate dev schema so dev runs don't touch prod tables.
- Add job alerts, data-freshness checks and a GitHub Actions workflow for `bundle deploy`.

## Setup notes

This repo contains **no credentials**. To run it yourself you need your own:

- Azure SQL Database with the 5 tables, and an ADF linked service with your own credentials
- ADLS Gen2 account with `bronze`, `silver`, `gold` containers, and a `cdc.json` (`{"cdc": "1900-01-01"}`) plus `empty.json` (`{}`) in each `<Table>_cdc` folder
- Databricks workspace with Unity Catalog, a storage credential and external locations
- A Logic App URL, entered where the pipeline shows `<YOUR-LOGIC-APP-URL>`

> The Azure resources were deleted after the project to avoid charges.

## Credits

Based on Ansh Lamba's Spotify end-to-end Azure data engineering tutorial.
