# End-to-End Crypto Data Engineering Project with Google Cloud & BigQuery

An end-to-end cloud data engineering project that ingests cryptocurrency market data from the CoinGecko REST API, stores raw and transformed datasets in Google Cloud Storage, orchestrates scheduled ETL workflows with Apache Airflow on Cloud Composer, and enables analytical queries in BigQuery.

**Maintainer:** VALASALA RAKESH

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Google Cloud](https://img.shields.io/badge/Google%20Cloud-4285F4?style=for-the-badge&logo=googlecloud&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?style=for-the-badge&logo=googlebigquery&logoColor=white)
![Cloud Storage](https://img.shields.io/badge/Cloud%20Storage-4285F4?style=for-the-badge&logo=googlecloudstorage&logoColor=white)
![Pandas](https://img.shields.io/badge/Pandas-150458?style=for-the-badge&logo=pandas&logoColor=white)
![REST API](https://img.shields.io/badge/REST%20API-CoinGecko-8DC63F?style=for-the-badge)

---

## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Data Source](#data-source)
- [End-to-End Data Pipeline](#end-to-end-data-pipeline)
- [Airflow DAG and Task Dependencies](#airflow-dag-and-task-dependencies)
- [Data Lake and Warehouse Design](#data-lake-and-warehouse-design)
- [Repository Structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Setup and Deployment](#setup-and-deployment)
- [BigQuery Analytics](#bigquery-analytics)
- [Data Quality and Reliability](#data-quality-and-reliability)
- [Validation and Expected Results](#validation-and-expected-results)
- [Future Enhancements](#future-enhancements)
- [Resource Cleanup](#resource-cleanup)
- [References](#references)
- [Maintainer and License](#maintainer-and-license)

## Project Overview

Cryptocurrency markets operate continuously, producing frequently changing prices, market capitalizations and trading volumes. This project demonstrates how to collect periodic market snapshots, preserve source data, transform it into a consistent analytical schema and load it into a cloud data warehouse for historical analysis.

The pipeline is designed to run every **10 minutes**, collecting the **top 10 cryptocurrencies by market capitalization** in USD using CoinGecko. Google Cloud Composer manages scheduling and task dependencies, while BigQuery provides a scalable SQL analytics layer.

### Key Features

- Scheduled REST API ingestion using Python and Apache Airflow.
- Raw JSON preservation in Google Cloud Storage for traceability and reprocessing.
- Data transformation using Python and Pandas, with CSV as the intermediate analytical format.
- Explicit BigQuery schema and append-based loading of historical snapshots.
- Managed workflow orchestration using Cloud Composer.
- SQL-based price trend, market capitalization and trading volume analysis.
- Architecture designed to support future streaming, medallion layers and BI dashboards.

### Project Scope

| Component | Scope in supplied project |
| --- | --- |
| Ingestion mode | Scheduled batch / near-real-time polling, not event streaming |
| Source | CoinGecko markets REST API |
| Schedule | Every 10 minutes |
| Coins per successful request | Up to 10 |
| Raw / transformed formats | JSON / CSV |
| Warehouse | BigQuery |
| Visualization | Planned Looker Studio / Looker integration |
| Deployment status | Deployment instructions provided; live execution not independently verified |

## Architecture

![Crypto Data Pipeline on Google Cloud](Architecture.png)

The architecture above illustrates the broader platform, including optional Cloud Run, Cloud Functions, Pub/Sub, schema management, medallion layers and visualization. The supplied Airflow DAG specifically implements scheduled API extraction, JSON and CSV storage, and BigQuery loading. The optional components are not required for the baseline implementation; no prediction model is implemented in the supplied code.

### Baseline Data Flow

```mermaid
flowchart LR
    API[CoinGecko REST API] --> E[Python API Extraction]
    E --> R[(GCS Raw JSON)]
    R --> T[Python / Pandas Transformation]
    T --> S[(GCS Transformed CSV)]
    S --> B[(BigQuery crypto_db.tbl_crypto)]
    B --> Q[SQL Analytics]
    Q -.-> L[Looker Studio - Planned]
    C[Cloud Composer / Apache Airflow] -. orchestrates .-> E
    C -. orchestrates .-> T
    C -. orchestrates .-> S
    C -. orchestrates .-> B
```

This is the intended logical data flow. In the supplied example, transformation reads a local JSON file rather than reading back from GCS. Reading and writing GCS directly across Airflow tasks is the recommended deployment adjustment because tasks may execute on different workers.

## Technology Stack

| Technology | Responsibility |
| --- | --- |
| CoinGecko API | Cryptocurrency market data source |
| Python | API extraction and custom ETL logic |
| Requests | HTTP API client |
| Pandas | Tabular transformation and CSV serialization |
| Apache Airflow | DAG scheduling, dependency management and task execution |
| Google Cloud Composer | Managed Airflow environment |
| Google Cloud Storage (GCS) | Raw and transformed data lake |
| Google BigQuery | Analytical data warehouse and SQL queries |
| Google Cloud IAM | Service account authentication and permissions |
| Looker Studio / Looker | Planned dashboard and reporting layer |

## Data Source

The pipeline uses CoinGecko's `/coins/markets` endpoint to retrieve market data in USD, ordered by descending market capitalization.

```http
GET https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&order=market_cap_desc&per_page=10&page=1&sparkline=false
```

| Parameter | Value | Purpose |
| --- | --- | --- |
| `vs_currency` | `usd` | Quote currency |
| `order` | `market_cap_desc` | Rank coins by market capitalization |
| `per_page` | `10` | Maximum number of coins per request |
| `page` | `1` | First result page |
| `sparkline` | `false` | Exclude sparkline data |

The supplied example uses an unauthenticated request. Configure a CoinGecko API key if required by your plan or endpoint access. Store credentials securely (for example, in Secret Manager or an Airflow connection) rather than committing them to the repository.

The top-10 membership can change over time; the pipeline does not guarantee continuous coverage of a fixed set of coins. Polling records periodic snapshots rather than every market event.

## End-to-End Data Pipeline

| Stage | Processing | Output |
| --- | --- | --- |
| 1. Extract | Request cryptocurrency market snapshots from CoinGecko | Raw JSON response |
| 2. Raw storage | Preserve the API response in GCS with a run-specific filename | JSON object |
| 3. Transform | Select analytical fields and add a processing timestamp | Pandas DataFrame / CSV |
| 4. Transformed storage | Upload the CSV to GCS | CSV object |
| 5. Warehouse setup | Create the BigQuery dataset and table with a defined schema | `crypto_db.tbl_crypto` |
| 6. Load | Load the current run's CSV using `WRITE_APPEND` | Historical snapshot rows |
| 7. Analyze | Query price, volume and market cap history | SQL results; dashboards planned |

At a 10-minute cadence, the nominal schedule is 6 runs per hour or 144 runs per day. With 10 records per successful run, the expected volume is approximately **1,440 rows per day** and **43,200 rows per 30-day month**, excluding failures, retries, duplicate loads or incomplete API responses. These are design estimates, not measured throughput.

## Airflow DAG and Task Dependencies

| Setting | Value |
| --- | --- |
| DAG ID | `crypto_exchange_pipeline` |
| Schedule | `timedelta(minutes=10)` |
| Catchup | `False` |
| Depends on past | `False` |
| GCP connection | `google_cloud_default` |
| BigQuery write disposition | `WRITE_APPEND` |

```mermaid
flowchart TD
    A[fetch_data_from_api] --> B[create_bucket]
    B --> C[upload_raw_data_to_gcs]
    C --> D[transformed_data]
    D --> E[upload_transformed_data_to_gcs]
    E --> F[create_bigquery_dataset]
    F --> G[create_bigquery_table]
    G --> H[load_to_bigquery]
```

### Airflow Operators

| Operator | Task / Responsibility |
| --- | --- |
| `PythonOperator` | `fetch_data_from_api`, `transformed_data` |
| `GCSCreateBucketOperator` | `create_bucket` |
| `LocalFilesystemToGCSOperator` | `upload_raw_data_to_gcs`, `upload_transformed_data_to_gcs` |
| `BigQueryCreateEmptyDatasetOperator` | `create_bigquery_dataset` |
| `BigQueryCreateEmptyTableOperator` | `create_bigquery_table` |
| `GCSToBigQueryOperator` | `load_to_bigquery` |

The example contains eight tasks across six operator classes. `PythonOperator` is a general Airflow operator; the other five are Google provider operators. In a recurring production DAG, provision persistent buckets, datasets and tables separately or configure creation tasks to safely handle existing resources.

## Data Lake and Warehouse Design

### Cloud Storage Layout

The baseline DAG uses one configured GCS bucket with two object prefixes. The labels `RAW_DATA_STORAGE` and `TRANSFORMED_DATA_STORAGE` in the architecture represent these logical storage zones.

```text
gs://<your-unique-bucket>/
├── raw_data/
│   └── crypto_raw_data_<run_timestamp>.json
└── transformed_data/
    └── crypto_transformed_data_<run_timestamp>.csv
```

The supplied DAG uses the Airflow `{{ ts_nodash }}` template in filenames. This separates scheduled runs but does not by itself guarantee end-to-end idempotency; retrying an append load can create duplicate rows.

### BigQuery Schema

- Dataset: `crypto_db`
- Table: `tbl_crypto`
- Grain: One cryptocurrency market snapshot per coin per extraction run (intended).

| Column | BigQuery Type | Mode | Description |
| --- | --- | --- | --- |
| `id` | STRING | REQUIRED | CoinGecko coin identifier |
| `symbol` | STRING | REQUIRED | Trading symbol |
| `name` | STRING | REQUIRED | Cryptocurrency name |
| `current_price` | FLOAT64 | NULLABLE | Market price in USD |
| `market_cap` | FLOAT64 | NULLABLE | Market capitalization in USD |
| `total_volume` | FLOAT64 | NULLABLE | Trading volume in USD reported by CoinGecko |
| `last_updated` | TIMESTAMP | NULLABLE | Source-reported update time |
| `timestamp` | TIMESTAMP | REQUIRED | Pipeline transformation time (UTC in supplied example) |

The supplied schema declares `FLOAT`, which corresponds to BigQuery `FLOAT64`. The CSV header is skipped during ingestion (`skip_leading_rows=1`). For production, consider partitioning by `DATE(timestamp)`, clustering by `id`, and using an exact decimal type where financial precision is required.

## Repository Structure

The following is a recommended repository layout. Only the documentation and architecture are supplied with this README package; the actual repository and runtime files have not been inspected.

```text
crypto-data-engineering-gcp-bigquery/
├── Architecture.png                 # Supplied GCP architecture
├── README.md                        # Project documentation
├── dags/
│   └── crypto_exchange_pipeline.py  # Airflow DAG
├── sql/
│   ├── price_trends.sql              # Historical price analysis
│   └── market_analysis.sql           # Market-cap and volume analysis
├── tests/
│   └── test_pipeline.py              # Suggested validation tests
└── requirements.txt                 # Environment-specific dependencies
```

## Prerequisites

- Google Cloud project with billing enabled.
- Permissions to create a Composer environment and the required storage and BigQuery resources.
- Google Cloud CLI (`gcloud`) for command-line deployment.
- A Cloud Composer environment with compatible Airflow, Google provider, `requests` and `pandas` versions.
- CoinGecko endpoint access and an API key if required.

## Setup and Deployment

### 1. Configure Google Cloud

```bash
gcloud auth login
gcloud config set project YOUR_GCP_PROJECT_ID

gcloud services enable \
  composer.googleapis.com \
  storage.googleapis.com \
  bigquery.googleapis.com
```

Use the Google Cloud Console to create a Cloud Composer environment. The supplied project targets Composer 2; select an available supported environment version and a small configuration for learning, and match the DAG imports and operators to that environment.

### 2. Configure Pipeline Settings

Set the following values in `dags/crypto_exchange_pipeline.py` (or externalize them into Airflow Variables or environment configuration):

```python
GCP_PROJECT = "your-gcp-project-id"
GCS_BUCKET = "your-globally-unique-bucket"
GCS_RAW_DATA_PATH = "raw_data/crypto_raw_data"
GCS_TRANSFORMED_PATH = "transformed_data/crypto_transformed_data"
BIGQUERY_DATASET = "crypto_db"
BIGQUERY_TABLE = "tbl_crypto"
```

Keep the GCS and BigQuery locations compatible. The supplied bucket example uses `US`; configure the dataset location accordingly. Use a supported storage class such as `STANDARD` rather than relying on the legacy `MULTI_REGIONAL` class in the example.

### 3. Configure IAM and Dependencies

Grant the Composer environment's service account only the permissions required to read and write the designated GCS objects, create resources if the DAG provisions them, and run BigQuery jobs and write to the target dataset. Prefer the environment service account and Application Default Credentials over downloadable service account keys. Configure `google_cloud_default` to use the intended identity and project.

Check that `requests`, `pandas`, and `apache-airflow-providers-google` are available and compatible with the selected Composer image. Add missing packages using Composer's PyPI package configuration; do not blindly upgrade its managed Airflow installation.

Before deploying the supplied sample, define the DAG before any operators reference it and address the worker-local filesystem, API error handling and repeated resource creation issues listed under [Data Quality and Reliability](#data-quality-and-reliability).

### 4. Upload the DAG to Cloud Composer

From the repository root, deploy the DAG file using the Composer CLI:

```bash
gcloud composer environments storage dags import \
  --environment YOUR_COMPOSER_ENV \
  --location YOUR_REGION \
  --source dags/crypto_exchange_pipeline.py
```

Alternatively, upload the file to the environment's DAGs folder in Cloud Storage.

### 5. Trigger and Monitor Execution

1. Open the Airflow UI from the Cloud Composer console.
2. Locate `crypto_exchange_pipeline` and check for import errors.
3. Unpause the DAG and trigger a test run manually.
4. Inspect task logs and verify all eight tasks succeed.
5. Check raw JSON and transformed CSV objects in GCS.
6. Open BigQuery and query `crypto_db.tbl_crypto`.
7. Confirm that subsequent scheduled runs append new snapshots without unintended duplicates.

## BigQuery Analytics

Replace `YOUR_GCP_PROJECT_ID` with the actual project ID before executing the queries.

### 1. Latest Available Snapshot per Cryptocurrency

```sql
SELECT id, symbol, name, current_price, market_cap, total_volume, `timestamp`
FROM `YOUR_GCP_PROJECT_ID.crypto_db.tbl_crypto`
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY id ORDER BY `timestamp` DESC, last_updated DESC
) = 1
ORDER BY market_cap DESC;
```

### 2. Daily Price Change (UTC)

```sql
WITH daily AS (
    SELECT id, symbol, DATE(`timestamp`) AS snapshot_date,
           current_price AS closing_price
    FROM `YOUR_GCP_PROJECT_ID.crypto_db.tbl_crypto`
    WHERE current_price IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY id, DATE(`timestamp`)
        ORDER BY `timestamp` DESC, last_updated DESC
    ) = 1
), previous AS (
    SELECT *,
           LAG(snapshot_date) OVER (PARTITION BY id ORDER BY snapshot_date) AS previous_date,
           LAG(closing_price) OVER (PARTITION BY id ORDER BY snapshot_date) AS previous_price
    FROM daily
)
SELECT id, symbol, snapshot_date, closing_price, previous_price,
       CASE WHEN DATE_DIFF(snapshot_date, previous_date, DAY) = 1
            THEN ROUND(100 * SAFE_DIVIDE(closing_price - previous_price, previous_price), 2)
       END AS daily_change_pct
FROM previous
ORDER BY snapshot_date DESC, id;
```

This computes the percentage change between the last collected observations of consecutive UTC days, not an official exchange closing price.

### 3. Daily Price and Trading Volume Trends

```sql
SELECT
    id,
    DATE(`timestamp`) AS snapshot_date,
    AVG(current_price) AS avg_sampled_price,
    MIN(current_price) AS min_sampled_price,
    MAX(current_price) AS max_sampled_price,
    AVG(total_volume) AS avg_reported_volume,
    COUNT(*) AS snapshot_count
FROM `YOUR_GCP_PROJECT_ID.crypto_db.tbl_crypto`
GROUP BY id, snapshot_date
ORDER BY snapshot_date DESC, id;
```

Reported volume is a market snapshot metric; summing overlapping volume snapshots would not produce a valid daily traded-volume measure.

### 4. Planned Visualization

Connect Looker Studio to BigQuery to build a dashboard featuring latest observed prices, historical price trends, market cap rankings, reported trading volume and daily price changes. Configure filters for coin and date range. Dashboard implementation is an extension, not a verified deliverable of the supplied DAG.

## Data Quality and Reliability

The following are recommended improvements and are not claimed as completed features of the supplied example.

| Concern | Recommended handling |
| --- | --- |
| API availability | Set HTTP timeouts, check status codes, handle 429 responses and retry transient failures with backoff. |
| Schema validation | Verify the payload is a list and validate required IDs, field types and timestamp formats before loading. |
| Distributed workers | Write raw data directly to GCS during extraction; read it from GCS during transformation and write transformed data back to GCS. Avoid relying on local files shared across tasks. |
| Idempotent loads | Use a stable snapshot/run identifier, load to staging, then `MERGE` on coin ID and snapshot ID; a timestamped filename alone is insufficient. |
| Infrastructure provisioning | Create bucket, dataset and table once, or safely handle already-existing resources. |
| Timestamp consistency | Preserve source update time and a stable, timezone-aware UTC extraction or snapshot timestamp across retries. |
| Overlapping runs | Limit active runs when appropriate and use per-run object paths. |
| Monitoring | Configure Airflow retries, failure alerts, execution logs and data freshness checks. |
| Security | Use least-privilege IAM, secure secret storage and no committed credentials. |
| Cost and performance | Partition and cluster BigQuery tables, apply GCS lifecycle policies and monitor Composer costs. |

## Validation and Expected Results

| Check | Expected outcome | Verification status |
| --- | --- | --- |
| DAG parsing | DAG visible without import errors | Not verified |
| Source extraction | Successful HTTP response containing up to 10 coin records | Not verified |
| Raw storage | Run-specific JSON object exists | Not verified |
| Transformation | CSV contains the eight schema fields | Not verified |
| BigQuery load | New snapshot rows present after successful run | Not verified |
| Historical schedule | Nominally 144 scheduled runs per day | Configuration-based estimate |
| Data freshness | Recent snapshots appear at the expected cadence | Not verified |
| Retry safety | No duplicates after retrying an identical snapshot | Improvement required |

Example warehouse validation:

```sql
SELECT COUNT(*) AS total_rows,
       COUNT(DISTINCT id) AS distinct_coins,
       MIN(`timestamp`) AS first_snapshot,
       MAX(`timestamp`) AS latest_snapshot
FROM `YOUR_GCP_PROJECT_ID.crypto_db.tbl_crypto`;
```

No live GCP deployment, task logs, query results, benchmark or dashboard evidence was supplied; actual results should be added after successful execution.

## Future Enhancements

- Extend the source to the top 50 cryptocurrencies, subject to API plan limits.
- Introduce an explicit medallion architecture with raw, bronze, silver and gold data zones.
- Add Pub/Sub and a streaming consumer for a suitable event-driven market data source.
- Decouple extraction using Cloud Run or Cloud Functions where appropriate.
- Add automated data quality tests, schema validation and monitoring.
- Implement partitioned BigQuery tables, incremental staging and deduplication.
- Build interactive Looker Studio dashboards.
- Manage cloud infrastructure with Terraform and DAG deployments through CI/CD.

## Resource Cleanup

Cloud Composer can incur ongoing costs even when a DAG is paused. Once the project is no longer needed, pause the DAG, export any data you want to keep, and delete the learning environment:

```bash
gcloud composer environments delete YOUR_COMPOSER_ENV \
  --location YOUR_REGION
```

After confirming that the resources are dedicated to this project, remove the project-specific GCS bucket and BigQuery dataset using the Cloud Console. Check for remaining storage, logs and other billable resources. Deleting these resources permanently removes data; do not delete shared infrastructure.

## References

- [CoinGecko API documentation](https://docs.coingecko.com/)
- [Google Cloud Composer documentation](https://cloud.google.com/composer/docs)
- [Google Cloud Storage documentation](https://cloud.google.com/storage/docs)
- [Google BigQuery documentation](https://cloud.google.com/bigquery/docs)
- [Apache Airflow documentation](https://airflow.apache.org/docs/)
- [Airflow Google provider documentation](https://airflow.apache.org/docs/apache-airflow-providers-google/stable/)
- [Looker Studio documentation](https://cloud.google.com/looker/docs/studio)

Project basis: supplied Crypto Data Pipeline (API → Cloud Composer → BigQuery) tutorial and architecture image.

## Maintainer and License

**VALASALA RAKESH** — Data Engineer

[GitHub](https://github.com/VALASALARAKESH)

**License:** All rights reserved for original repository content, subject to any applicable third-party rights and licenses. The supplied tutorial and architecture may contain third-party material; this statement does not grant rights over that material. No separate repository license file was provided or verified.

---

*An end-to-end Google Cloud data engineering project demonstrating API ingestion, cloud storage, ETL orchestration and analytical warehousing.*
