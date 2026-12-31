# CDEBite Data Platform

A multi-source data platform for consolidating food delivery data, transforming it into reliable analytical models, and making it available for business reporting.

## 1. Project Overview

CDEBite is an on-demand food delivery platform headquartered in Lisbon, Portugal. It connects customers with restaurants and couriers across Lisbon, Porto, Braga and Coimbra.

The business data was spread across three separate systems: a PostgreSQL database containing transactional records, Amazon S3 containing event and courier telemetry data, and Google Sheets used for operational and commercial tracking.

Working across these systems made it difficult to get a consistent view of business performance. Payment attempts, delivery activity, customer behaviour, restaurant commission agreements and courier compensation were not available in one place.

I built this platform to bring those sources together, preserve the original data, and transform it into a central analytical warehouse. The resulting models are designed to support reporting across finance, delivery operations and marketing.

## 2. Business Background and Objectives

The project addresses four main business problems:

**Order profitability and financial reconciliation**

Payment retries, promotional discounts, restaurant commission agreements, courier compensation and customer refunds are recorded separately. Bringing these records together makes it possible to analyse the financial components of an order more consistently.

**Delivery performance**

The business needs better visibility into restaurant preparation times, courier activity, delivery durations, cancellations and differences across cities.

**Marketing and customer behaviour**

App events and promotional data can be used to examine the customer journey, campaign usage and where users leave the ordering process.

**Data reliability**

Duplicate events, inconsistent identifiers, spreadsheet date formats, nullable fields and late-arriving records can affect reporting. The platform applies validation and transformation rules to address these issues before data reaches the reporting layer.

The main objectives were to:

- Extract data from PostgreSQL, Amazon S3 and Google Sheets.
- Store source data in Parquet format in Google Cloud Storage.
- Load the data into BigQuery.
- Clean, standardise and model the data using dbt.
- Orchestrate ingestion and transformation with Apache Airflow.
- Provision cloud infrastructure using Terraform.
- Package the application and Airflow DAGs in Docker.
- Automate code checks and image publishing with GitHub Actions.
- Provide a reliable foundation for business analysis and reporting.

## 3. Data Sources

The platform works with eleven datasets across three source systems.

| Source | Datasets | Description |
|---|---|---|
| Supabase PostgreSQL | `users`, `restaurants`, `orders`, `order_items`, `payments`, `couriers` | Transactional data covering customers, restaurants, orders, payments and couriers. |
| Amazon S3 | `app_events`, `driver_gps_pings` | Partitioned Parquet data containing application events and courier GPS telemetry. |
| Google Sheets | `support_refunds_disputes`, `restaurant_commission_contracts`, `marketing_campaigns_promos`, `courier_shifts_incentives` | Operational and commercial trackers maintained outside the transactional database. |

The PostgreSQL database contains 73,851 records across its six tables. The four Google Sheets contain 4,379 records in total.

Each source required a different extraction approach:

- PostgreSQL records are extracted through Python using `psycopg`.
- S3 objects are discovered and copied using `boto3`, retaining their source hierarchy.
- Google Sheets are accessed through the Google Sheets API using a dedicated service account.

## 4. Architecture

The platform follows a raw data lake and central data warehouse approach.

**Architecture diagram**

<!-- Add your draw.io architecture diagram here -->
![CDEBite end-to-end architecture](docs/cdebite-architecture.png)

The diagram should show the three source systems, Python ingestion, Google Cloud Storage, BigQuery, dbt, Airflow, Terraform, Docker, GitHub Actions and Artifact Registry.

At a high level, the data moves through the following stages:

1. **Source extraction:** Python ingestion modules extract data from PostgreSQL, S3 and Google Sheets.
2. **Raw storage:** Extracted datasets are stored in Google Cloud Storage in Parquet format, with ingestion metadata.
3. **Warehouse loading:** Raw Parquet data is loaded into the `cdebite_raw` BigQuery dataset.
4. **Transformation:** dbt cleans and standardises the raw data, builds intermediate models and creates analytical fact and dimension tables.
5. **Orchestration:** Airflow coordinates the ingestion, loading and transformation tasks.
6. **Analytics:** The resulting BigQuery marts are available for reporting and further analysis.

For PostgreSQL, the platform supports both full snapshot extraction and timestamp-based incremental ingestion. The incremental workflow uses previously committed watermarks stored in Google Cloud Storage to identify records for extraction. Extracted records are written to Parquet, loaded into BigQuery staging tables and merged into the raw warehouse tables. The checkpoint is updated only after the corresponding BigQuery merges complete successfully.

Google Cloud Storage acts as the raw data lake, while BigQuery serves as the central analytical warehouse. The transformed datasets are maintained in BigQuery rather than exported into a second object-storage layer.

## 5. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Source extraction, data handling and ingestion logic |
| PostgreSQL / Supabase | Transactional source database |
| Amazon S3 | Source storage for event and telemetry Parquet files |
| Google Sheets API | Access to operational and commercial trackers |
| Google Cloud Storage | Raw data lake |
| BigQuery | Central data warehouse |
| Parquet / PyArrow | Columnar storage and schema-controlled data handling |
| dbt | Data cleaning, transformation, dimensional modelling and testing |
| Apache Airflow | Workflow orchestration |
| Docker | Application and Airflow containerisation |
| Terraform | Cloud infrastructure provisioning |
| GitHub Actions | CI/CD automation |
| Google Artifact Registry | Docker image storage |
| Power BI | Business reporting and visualisation |

## 6. Data Ingestion

The ingestion layer is implemented in Python and organised around the different source systems.

### PostgreSQL

The six transactional tables are extracted from the `cde_capstone_project` schema.

The extraction process uses PostgreSQL server-side cursors and fetches records in batches of 5,000. This avoids loading entire tables into memory at once.

Explicit PyArrow schemas are used when writing Parquet files so that database types are handled consistently. The extracted data also carries metadata such as:

- `source_table`
- `loaded_at`
- `extraction_run_id`

A snapshot manifest is published only after all six table uploads have completed successfully. This provides a clear record of a completed extraction and supports controlled replay.

**Incremental extraction**

In addition to full snapshot extraction, the platform now supports timestamp-based incremental PostgreSQL ingestion.

The incremental extraction process uses the following timestamp columns:

| PostgreSQL table | Watermark column |
|---|---|
| `users` | `updated_at` |
| `restaurants` | `updated_at` |
| `orders` | `updated_at` |
| `payments` | `updated_at` |
| `order_items` | `created_at` |
| `couriers` | `created_at` |

The extraction process uses a 24-hour overlap when evaluating records against the previously committed watermark. This provides a window for capturing records that may have arrived late or been updated close to the previous extraction boundary.

The incremental workflow follows these steps:

1. Reads the previously committed watermarks from a checkpoint stored in Google Cloud Storage.
2. Extracts records from PostgreSQL using the configured timestamp column and overlap window.
3. Writes the extracted records to Parquet files in the raw GCS bucket.
4. Loads the extracted data into temporary BigQuery staging tables.
5. Validates the staged data before merging.
6. Uses BigQuery MERGE statements to insert new records and update existing records in the raw tables.
7. Publishes the updated checkpoint only after the required merges complete successfully.

The checkpoint is maintained in:

`gs://cdebite-raw-517321/postgres/cde_capstone_project/_checkpoints/incremental.json`

This approach allows subsequent runs to process changes since the previous successful extraction rather than repeatedly extracting the complete PostgreSQL tables.

**Implementation considerations**

This is timestamp-based incremental extraction, not Change Data Capture (CDC). The source timestamp columns are not indexed, and hard-deleted records cannot be detected through the current extraction approach. The `created_at` columns used for `order_items` and `couriers` also do not capture updates to existing records.

The 24-hour overlap helps address late-arriving changes, but it does not guarantee that every possible source modification or deletion will be captured. Periodic full snapshots remain useful for reconciliation and recovery.

### Amazon S3

The S3 ingestion module discovers Parquet objects in the source bucket and copies them into the raw GCS bucket.

The process preserves the source directory hierarchy and uses object metadata, including ETag and file size, to identify unchanged objects and avoid unnecessary copies.

The source datasets include application events and courier GPS pings. Raw records are preserved so that deduplication and other analytical rules can be applied downstream.

### Google Sheets

Four operational and commercial trackers are extracted through the Google Sheets API.

The ingestion process checks spreadsheet structure, headers, row lengths and empty values before converting the records to Parquet.

A dedicated service account is used to access the spreadsheets and upload the resulting files to GCS. Service account impersonation and Application Default Credentials are used to avoid committing long-lived credentials to the repository.

## 7. Data Warehouse and dbt Modelling

BigQuery is organised into four datasets:

| Dataset | Purpose |
|---|---|
| `cdebite_raw` | Source data loaded from the raw Parquet files |
| `cdebite_stg` | Cleaned and standardised source models |
| `cdebite_int` | Intermediate transformations and business logic |
| `cdebite_marts` | Final fact and dimension models for analytics |

The dbt project separates source cleaning from business transformations and final analytical models.

The staging layer handles issues such as inconsistent naming, data types, identifiers and timestamp representations.

The intermediate layer brings related datasets together and applies business rules.

The marts layer provides fact and dimension models for downstream reporting.

### Data quality and modelling decisions

Some of the important decisions made during profiling and modelling include:

- Normalising refund order identifiers by removing the optional leading `#`, trimming whitespace and standardising case before joining to orders.
- Modelling payments at payment-attempt grain because an order can have more than one payment attempt.
- Deduplicating GPS pings downstream using `ping_id` and retaining the record with the latest `received_at`.
- Matching restaurant commission agreements to orders using the contract period valid when the order was placed.
- Converting Google Sheets serial dates into timestamps while preserving fractional-day precision.
- Keeping event timestamps separate from ingestion or receipt timestamps.

These decisions help prevent incorrect joins, duplicated financial values and misleading operational metrics.

### dbt lineage

<!-- Add the dbt lineage graph here after generating it with dbt docs. -->

![CDEBite dbt model lineage](docs/dbtlineage.png)

The lineage graph will show how source tables flow through staging and intermediate models into the final fact and dimension tables.

### dbt validation

The completed dbt build produced the following results:

- 29 models
- 122 tests
- 151 total operations
- All operations passed

## 8. Workflow Orchestration with Apache Airflow

Apache Airflow coordinates the multi-source ingestion, PostgreSQL snapshot replay and PostgreSQL incremental ingestion workflows.

Three DAGs are included:

**Successful main pipeline run**

![CDEBite main Airflow DAG run](docs/cdebitepipelinegraph.png)

### Snapshot replay: `cdebite_postgres_snapshot_replay`

This DAG supports replaying an explicitly selected immutable PostgreSQL snapshot manifest. It provides a controlled way to restore a known snapshot into the raw warehouse tables.

The replay workflow uses replacement loading for the selected snapshot. It is not an incremental ingestion process.

**Successful snapshot replay DAG run**

![CDEBite PostgreSQL replay DAG run](docs/snapshotgraph.png)

The full pipeline has been executed successfully in the Dockerised Airflow environment, including the dbt build.

### PostgreSQL incremental ingestion: `cdebite_postgres_incremental`

This DAG handles timestamp-based incremental extraction of the six PostgreSQL source tables.

The workflow is separated into extraction, staging, validation and merge operations. It reads the previously committed watermarks from the GCS checkpoint, extracts qualifying records using the configured timestamp columns and 24-hour overlap, and writes the extracted data to Parquet in GCS.

The extracted records are subsequently loaded into BigQuery staging tables and merged into the existing raw tables. The checkpoint is updated only after the required merges complete successfully.

The DAG includes retry handling, task execution timeouts and failure notification. A dedicated Airflow pool controls concurrent writes to the PostgreSQL raw warehouse tables.

**Successful PostgreSQL incremental ingestion DAG run**

![CDEBite PostgreSQL incremental ingestion DAG run](docs/postgresincrementaldag.png)

The workflows have been executed successfully in the local Docker Compose Airflow environment, including the multi-source pipeline, PostgreSQL snapshot replay and PostgreSQL incremental ingestion.

## 9. Infrastructure as Code with Terraform

Terraform is used to provision the Google Cloud infrastructure required by the platform.

The infrastructure includes:

- Google Cloud Storage buckets for raw data and Terraform state.
- BigQuery datasets for the warehouse layers.
- Service accounts and IAM permissions.
- Required Google Cloud service access and related configuration.

The Terraform state is stored remotely in a Google Cloud Storage bucket rather than relying on a local state file.

This makes infrastructure changes easier to track and the environment more reproducible.

## 10. Docker and Containerisation

The application and Airflow environment are packaged into a Docker image.

The Docker image includes the Python ingestion code, Airflow DAGs, required dependencies and the tools needed to run the pipeline, including dbt and the Google Cloud CLI.

Docker Compose is used to run the Airflow environment alongside its supporting PostgreSQL service.

The image is published to Google Artifact Registry:

`europe-west3-docker.pkg.dev/cdebite-517321/cdebite-images/cdebite`

The initial release image is tagged `1.0.0`. GitHub Actions also publishes images using the commit SHA and the `latest` tag.

Credentials are supplied to the runtime environment separately and are not stored in the Docker image or committed to the repository.

## 11. CI/CD with GitHub Actions

GitHub Actions automates code checks and Docker image publishing.

The workflow is configured with path filters so that changes to relevant application, DAG, dbt, Docker and dependency files trigger the pipeline. Changes to unrelated files, such as documentation-only updates, do not trigger a build.

### Continuous Integration

The CI job:

1. Checks out the repository.
2. Sets up Python.
3. Installs Ruff.
4. Runs Python linting against the ingestion source code.
5. Builds the Docker image to verify that the container can be built.

### Continuous Deployment

After a successful CI run, a push to `main` triggers the CD job.

The CD job:

1. Authenticates to Google Cloud using Workload Identity Federation.
2. Configures Docker authentication for Artifact Registry.
3. Builds the application image.
4. Tags the image with the commit SHA and `latest`.
5. Pushes both tags to Google Artifact Registry.

Workload Identity Federation is used for GitHub Actions authentication rather than storing a long-lived Google Cloud service account key in GitHub secrets.

**Successful GitHub Actions CI/CD run**

![CDEBite GitHub Actions CI/CD successful run](docs/cicd.png)

The current workflow publishes the image to Artifact Registry. It does not automatically replace or redeploy an already running Airflow environment.

## 12. Running the Project

The project uses Docker Compose to run the containerised Airflow environment.

### Prerequisites

You will need:

- Git
- Docker Desktop with WSL2 integration enabled, or a working Docker Engine and Docker Compose installation
- Access to the required Google Cloud project and resources
- AWS credentials for the source S3 bucket
- PostgreSQL connection credentials
- Google Sheets API access
- dbt profile configuration for BigQuery

### Clone the repository

```bash
git clone https://github.com/GaniuKuku/CDEBite.git
cd CDEBite
```

### Configure credentials

Before starting the environment, configure the required credentials and local configuration files.

The Compose setup expects the following host-side configuration:

- A project `.env` file containing the required environment variables.
- AWS credentials under `~/.aws`.
- Google Application Default Credentials at `~/docker-gcloud/adc.json`.
- Google Cloud CLI configuration at `~/docker-gcloud/config`.
- dbt profiles at `~/.dbt/profiles.yml`.

Use your own authorised credentials. Do not commit `.env` files, service account keys, AWS credentials or other secrets to GitHub.

### Start the environment

From the repository root, run:

```bash
docker compose -f docker/compose.yaml up -d
```

Check that the containers are running:

```bash
docker compose -f docker/compose.yaml ps
```

Open the Airflow interface:

```text
http://localhost:8080
```

Log in with the credentials configured for your Airflow environment.

### Run the pipeline

From the Airflow interface, the following DAGs can be triggered:

**Full multi-source pipeline**

1. Locate `cdebite_multi_source_pipeline`.
2. Trigger the DAG.
3. Monitor task execution and logs.
4. Check the resulting BigQuery datasets.

**PostgreSQL snapshot replay**

Locate `cdebite_postgres_snapshot_replay` and trigger it when replaying a specific immutable snapshot manifest.

**PostgreSQL incremental ingestion**

1. Locate `cdebite_postgres_incremental`.
2. Trigger the DAG.
3. Monitor extraction, staging, validation and merge tasks.
4. Check the updated PostgreSQL raw tables in BigQuery.
5. Verify the committed checkpoint in the GCS bucket.

The incremental workflow uses its stored checkpoint to determine the next extraction window. It does not require manually specifying a new watermark for each run.
## 13. Validation and Results

Validation was carried out at different stages rather than relying only on successful task execution.

The work included:

- Comparing PostgreSQL source and destination row counts.
- Checking schemas and data types.
- Profiling null values and duplicate records.
- Investigating inconsistent identifiers and date formats.
- Validating the S3 ingestion process and object discovery.
- Comparing Google Sheets records with their BigQuery raw tables.
- Running dbt tests against the transformed models.
- Executing the complete pipeline in the Dockerised Airflow environment.
- Replaying an explicitly selected PostgreSQL snapshot and checking the resulting table counts.

The PostgreSQL snapshot reconciliation covered 73,851 records across six tables.

| PostgreSQL table | Reconciled rows |
|---|---:|
| `users` | 2,000 |
| `restaurants` | 120 |
| `orders` | 15,500 |
| `order_items` | 38,754 |
| `payments` | 17,327 |
| `couriers` | 150 |
| **Total** | **73,851** |

The timestamp-based PostgreSQL incremental ingestion workflow was also executed successfully. The run validated the extraction, Parquet storage, BigQuery staging, destination merge and checkpoint update process across the six PostgreSQL source tables. The checkpoint was committed after the required BigQuery merges completed successfully.

The final dbt build completed with 29 models and 122 tests passing.

## 14. Analytics and Business Use Cases

The final BigQuery marts provide a foundation for business reporting and further analysis.

The main analytical areas include:

**Financial analysis**

Payment attempts, collections, discounts, commission agreements and refund records can be analysed together. However, a complete contribution margin or profit figure requires confirmed business rules for commission calculations, courier cost allocation and refund disbursement.

**Delivery operations**

Order timestamps and courier telemetry can be used to examine preparation and delivery durations, courier activity and differences across cities.

**Marketing and customer behaviour**

Application events and promotional data provide a basis for examining funnel activity, promotion usage and customer ordering behaviour.

Power BI can connect directly to the `cdebite_marts` BigQuery dataset for reporting.

## 15. Known Limitations and Future Improvements

There are a few areas that would need further work before treating this as a fully production-operational platform.

- **PostgreSQL change tracking:** Timestamp-based incremental ingestion is implemented using `updated_at` and `created_at` columns with a 24-hour overlap. However, the source timestamp columns are not indexed, hard deletions are not captured, and changes to existing `order_items` and `couriers` records cannot be detected through their `created_at` columns. Periodic full snapshots remain useful for reconciliation.
- **Automated testing in CI:** The GitHub Actions workflow currently performs Ruff linting and Docker image build validation. dbt model execution and data-quality tests are performed through the Airflow workflow rather than as separate GitHub Actions CI jobs.
- **Runtime deployment:** The Docker image is published to Artifact Registry, while Airflow is operated locally using Docker Compose. Automatic deployment of new images to a remotely hosted Airflow environment is not configured.
- **Alert configuration:** Failure notification should be validated in each deployed environment, including the Docker environment.
- **Backfill and recovery:** The snapshot replay DAG supports restoration of a selected immutable snapshot. A broader historical backfill and recovery strategy remains an area for further development.
- **Financial definitions:** Some profitability calculations require additional confirmation of business rules before they can be reported as definitive measures.

These limitations are documented so that the current capabilities of the platform are clear and future improvements can be planned properly.

## 16. Repository Structure

The repository is organised around ingestion, orchestration, transformation, infrastructure and deployment.

```text
CDEBite/
├── .github/
│   └── workflows/
│       └── ci-cd.yml
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── tests/
│   ├── macros/
│   └── dbt_project.yml
├── docker/
│   ├── Dockerfile
│   ├── Dockerfile.dockerignore
│   ├── compose.yaml
│   └── requirements-docker.txt
├── docs/
│       ├── cdebite-architecture.png
│       ├── airflow-main-dag-run.png
│       ├── airflow-replay-dag-run.png
│       ├── github-actions-ci-cd-success.png
│       └── dbt-lineage.png
├── airflow/
│   └── dags/
│       ├── cdebite_pipeline.py
│       ├── cdebite_postgres_snapshot_replay.py
│       └── cdebite_postgres_incremental.py
├── src/
│   └── cdebite/
│       ├── pipelines/
│       │   ├── postgres_incremental.py
│       │   └── postgres_incremental_load.py
│       ├── storage/
│       │   └── postgres_checkpoint.py
│       └── sources/
│           └── postgres.py
├── terraform/
│   └── ...
├── tests/
├── requirements.txt
├── pyproject.toml
└── README.md
```

The tree above shows the main project areas. Individual files and subdirectories may differ as the implementation evolves.

## 17. Final Note

CDEBite brought together transactional, event-driven and manually maintained data that previously lived in separate systems. The work involved more than moving records between services. It required understanding the source data, deciding how each source should be extracted, preserving the raw records, handling data quality issues and building models that can be used for analysis.

The result is a working multi-source data platform with automated orchestration, a tested dbt transformation layer, Terraform-managed cloud infrastructure, Docker containerisation and a GitHub Actions workflow for image publishing.
