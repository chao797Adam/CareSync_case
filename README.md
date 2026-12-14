# CareSync Healthcare Data Engineering

An end-to-end batch lakehouse project for a simulated healthcare network, implemented using Databricks Free Edition, Unity Catalog, Delta Lake, PySpark and dbt. The pipeline integrates hospital, doctor, patient, insurance and laboratory data into three analytics-ready reporting marts.

## 1. Project Overview

The project adapts the CareSync reference architecture to a lightweight lakehouse implementation. Instead of provisioning PostgreSQL, Azure Data Factory, ADLS and an Azure SQL metadata control database, it simulates relational sources using Unity Catalog tables and stores incoming CSV files in managed volumes. PySpark handles Bronze ingestion; dbt handles Silver and Gold transformations and data quality.

| Outcome | Result |
|---|---:|
| Bronze Delta tables | 5 |
| Silver dbt models | 6 |
| Gold dbt models | 3 |
| Data tests passed | 60/60 |
| Final dbt build | 69/69 |
| Laboratory records reconciled | 8,248 |
| No-change row-count checks | 13/13 |

## 2. Architecture

```mermaid
flowchart TD
    A[Simulated relational source tables] --> C[PySpark ingestion notebook]
    B[CSV files in Unity Catalog volumes] --> C
    C --> D[Bronze: 5 Delta tables]
    D --> E[Silver: FULL / MERGE / APPEND]
    F[Generated calendar dimension] --> E
    E --> G[Gold: patient_360]
    E --> H[Gold: hospital_daily_summary]
    E --> I[Gold: lab_test_trends]
    E --> J[33 Silver data tests]
    G --> K[27 Gold data tests]
    H --> K
    I --> K
```

## 3. Technology Stack

- Databricks Free Edition and Unity Catalog: managed tables, volumes and SQL warehouse.
- PySpark and Delta Lake: batch ingestion, Auto Loader, checkpoints and Delta history.
- dbt Core 1.12.6 and dbt-databricks 1.13.0: SQL transformations, dependencies and automated tests.
- Python, SQL, YAML, VS Code and PowerShell: local development.

## 4. Source Data and Initialization

The `Source Initialization` notebook prepares the simulated source system. Run initialization only once; seed INSERT statements are not intended for repeated execution.

| Source | Format | Initial rows | Final rows |
|---|---|---:|---:|
| hospitals | Delta source table | 50 | 51 |
| doctors | Delta source table | 500 | 502 |
| patients | Delta source table | 5,000 | 5,003 |
| insurance_providers | CSV snapshot | 25 | 30 |
| lab_results | CSV batches | 8,228 | 8,248 |

Create the catalog, schemas and volumes if they do not exist:

```sql
CREATE CATALOG IF NOT EXISTS doc_hospital;
CREATE SCHEMA IF NOT EXISTS doc_hospital.source;
CREATE SCHEMA IF NOT EXISTS doc_hospital.bronze;
CREATE VOLUME IF NOT EXISTS doc_hospital.source.raw_files;
CREATE VOLUME IF NOT EXISTS doc_hospital.source.checkpoints;
```

Create and populate `source.hospitals`, `source.doctors` and `source.patients` using the adapted Spark SQL seed logic in the initialization notebook. The relational sources include `created_at` and `updated_at` timestamps. Upload the initial CSV files into their respective folders:

```text
/Volumes/doc_hospital/source/raw_files/
├── insurance_providers/
│   └── insurance_providers.csv
└── lab_results/
    └── lab_results_2026_09_14_1329.csv
```

## 5. Bronze Layer Implementation

The repeatable `source_to_bronze` notebook uses different ingestion strategies according to source semantics.

| Source | Bronze strategy | Silver strategy |
|---|---|---|
| hospitals | Full CTAS | FULL |
| doctors | Full CTAS | FULL |
| patients | Full CTAS | Incremental MERGE |
| insurance_providers | Latest snapshot overwrite | FULL |
| lab_results | Auto Loader append | Incremental APPEND |

### 5.1 Relational source ingestion

```python
from pyspark.sql.functions import col, current_timestamp

bronze_schema = "doc_hospital.bronze"
raw_path = "/Volumes/doc_hospital/source/raw_files"
checkpoint_path = "/Volumes/doc_hospital/source/checkpoints"

for table in ["hospitals", "doctors", "patients"]:
    spark.sql(f"""
        CREATE OR REPLACE TABLE {bronze_schema}.{table}
        USING DELTA AS
        SELECT *, current_timestamp() AS ingested_at
        FROM doc_hospital.source.{table}
    """)
```

### 5.2 Insurance snapshot ingestion

Insurance files are complete snapshots, not incremental events. Appending both snapshots would produce 55 rows with repeated provider IDs. The latest snapshot replaces the Bronze table, while historical files remain in the raw volume.

```python
table = "insurance_providers"
files = [f for f in dbutils.fs.ls(f"{raw_path}/{table}/")
         if f.name.endswith(".csv")]
latest_file = max(files, key=lambda f: f.modificationTime)

df = (spark.read.format("csv")
      .option("header", "true")
      .load(latest_file.path)
      .withColumn("source_file", col("_metadata.file_path"))
      .withColumn("ingested_at", current_timestamp()))

(df.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable(f"{bronze_schema}.{table}"))
```

File modification time is the snapshot ordering convention for this controlled demo; a production pipeline should use an explicit snapshot version or business timestamp.

### 5.3 Laboratory incremental file ingestion

```python
table = "lab_results"
df = (spark.readStream.format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("header", "true")
      .option("cloudFiles.inferColumnTypes", "true")
      .option("cloudFiles.schemaLocation", f"{checkpoint_path}/{table}/schema")
      .load(f"{raw_path}/{table}/")
      .withColumn("source_file", col("_metadata.file_path"))
      .withColumn("ingested_at", current_timestamp()))

query = (df.writeStream.format("delta")
         .outputMode("append")
         .option("checkpointLocation", f"{checkpoint_path}/{table}/checkpoint")
         .trigger(availableNow=True)
         .toTable(f"{bronze_schema}.{table}"))
query.awaitTermination()
```

AvailableNow processes available files and terminates. Persistent checkpoints track file ingestion across runs. This is incremental batch processing using Structured Streaming, not a continuously running real-time pipeline.

## 6. dbt Project Configuration

Install the adapter in a Python virtual environment and initialize the project if starting from scratch:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install dbt-databricks==1.13.0
dbt init caresync
```

Configure the local `profiles.yml` with the SQL warehouse hostname and HTTP path. Keep credentials outside Git.

```yaml
caresync:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: doc_hospital
      schema: default
      host: "{{ env_var('DATABRICKS_HOST') }}"
      http_path: "{{ env_var('DATABRICKS_HTTP_PATH') }}"
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      threads: 4
```

```powershell
dbt debug
dbt parse
```

In `dbt_project.yml`, configure the model directories:

```yaml
models:
  caresync:
    silver:
      +schema: silver
      +materialized: table
    gold:
      +schema: gold
      +materialized: table
```

Use `macros/schema.sql` to prevent dbt from prefixing custom schemas with the target schema:

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```

Register Bronze sources in `models/sources.yml`:

```yaml
version: 2
sources:
  - name: bronze
    database: doc_hospital
    schema: bronze
    tables:
      - name: hospitals
      - name: doctors
      - name: patients
      - name: insurance_providers
      - name: lab_results
```

## 7. Silver Layer Implementation

### 7.1 FULL models

Hospitals and doctors are rebuilt from Bronze on every run. Example `hospitals.sql` (doctors uses the same pattern):

```sql
{{ config(materialized='table', schema='silver') }}
select *,
    current_timestamp() as insert_timestamp,
    current_timestamp() as update_timestamp
from {{ source('bronze', 'hospitals') }}
```

Insurance providers use the same FULL strategy with explicit typing:

```sql
{{ config(materialized='table', schema='silver') }}
select
    cast(insurance_provider_id as int) as insurance_provider_id,
    provider_name, provider_type, contact_email, coverage_region,
    source_file, ingested_at,
    current_timestamp() as insert_timestamp,
    current_timestamp() as update_timestamp
from {{ source('bronze', 'insurance_providers') }}
```

### 7.2 Incremental MERGE — patients

```sql
{{ config(
    materialized='incremental', schema='silver',
    incremental_strategy='merge', unique_key='patient_id',
    merge_exclude_columns=['insert_timestamp']
) }}
select *,
    current_timestamp() as insert_timestamp,
    current_timestamp() as update_timestamp
from {{ source('bronze', 'patients') }}
{% if is_incremental() %}
where updated_at > (
    select coalesce(max(updated_at), cast('1900-01-01' as timestamp))
    from {{ this }}
)
{% endif %}
```

The source `updated_at` watermark selects changed records, rather than the Bronze `ingested_at` which is refreshed during CTAS. MERGE updates existing patients and inserts new patients while preserving their original Silver insert timestamp.

### 7.3 Incremental APPEND — lab_results

```sql
{{ config(materialized='incremental', schema='silver', incremental_strategy='append') }}
select
    cast(lab_result_id as bigint) as lab_result_id,
    cast(patient_id as bigint) as patient_id,
    cast(hospital_id as bigint) as hospital_id,
    cast(doctor_id as bigint) as doctor_id,
    test_name,
    cast(test_date as date) as test_date,
    cast(result_value as double) as result_value,
    result_unit, result_status,
    cast(reported_at as timestamp) as reported_at,
    _rescued_data, source_file, ingested_at,
    current_timestamp() as insert_timestamp,
    current_timestamp() as update_timestamp
from {{ source('bronze', 'lab_results') }}
{% if is_incremental() %}
where ingested_at > (
    select coalesce(max(ingested_at), cast('1900-01-01' as timestamp))
    from {{ this }}
)
{% endif %}
```

The file ingestion checkpoint and Silver ingestion timestamp watermark operate at different stages. The append strategy assumes new files contain new laboratory IDs.

### 7.4 Calendar dimension

`models/silver/calendar.sql` generates a standalone date dimension from 1940-01-01 through 2030-12-31 (33,238 expected dates). It includes date keys, year, quarter, month, week, day names, weekend flags and period boundaries. The core date-generation logic is:

```sql
with dates as (
    select explode(sequence(to_date('1940-01-01'),
                            to_date('2030-12-31'), interval 1 day)) as calendar_date
)
select cast(date_format(calendar_date, 'yyyyMMdd') as int) as date_key,
       calendar_date as date,
       year(calendar_date) as year,
       month(calendar_date) as month,
       date_format(calendar_date, 'MMMM') as month_name,
       concat(year(calendar_date), '-', lpad(month(calendar_date), 2, '0')) as year_month,
       concat(year(calendar_date), lpad(month(calendar_date), 2, '0')) as year_month_key
from dates
```

This excerpt shows the fields required by Gold; the project model includes additional calendar attributes.

## 8. Incremental Load Validation

After the initial load, the `Source Incremental Load` notebook simulates one new hospital, two new doctors, three new patients and updates to existing records. Upload `insurance_providers2.csv` and `lab_results_2026_09_14_1440.csv` into the existing raw folders. Run the Bronze notebook again and execute `dbt run --select silver`.

The patient watermark identifies five changed records (three inserts and two updates). Because the MERGE had already completed when the filter was inspected, Delta Time Travel was used to recover the previous Silver watermark:

```sql
select * from doc_hospital.bronze.patients
where updated_at > (
    select max(updated_at)
    from doc_hospital.silver.patients VERSION AS OF 0
);
```

![Patient incremental filter validation](Assets/patients_incremental_filter_validation.png)

Delta MERGE operation metrics confirmed 5 source rows, 3 inserts and 2 updates. To inspect the metrics:

```python
from pyspark.sql.functions import col

display(spark.sql("DESCRIBE HISTORY doc_hospital.silver.patients")
    .filter(col("operation") == "MERGE")
    .select("version", "operation",
        col("operationMetrics")["numSourceRows"].alias("source_rows"),
        col("operationMetrics")["numTargetRowsInserted"].alias("inserted"),
        col("operationMetrics")["numTargetRowsUpdated"].alias("updated")))
```

Insurance snapshot replacement produced 30 rows rather than 55. The new laboratory file added 20 records, bringing the total to 8,248.

## 9. Silver Data Quality

CSV identifiers, dates, timestamps and numerical values are explicitly cast in Silver. Generic tests in `models/silver/schema.yml` validate primary keys, required fields and foreign-key relationships.

| Test type | Count |
|---|---:|
| Unique | 7 |
| Not null | 20 |
| Relationships | 6 |
| Total | 33 |

```powershell
dbt test --select silver
```

Example relationship test:

```yaml
- name: patient_id
  data_tests:
    - not_null
    - relationships:
        arguments:
          to: ref('patients')
          field: patient_id
```

## 10. Gold Reporting Data Marts

All three Gold models use table materialization and are fully rebuilt. The business design follows the reference project's source-to-target mapping direction, with adapted field names, calendar enrichment and data types rather than an identical output schema.

| Model | Grain | Rows | Columns |
|---|---|---:|---:|
| patient_360 | One row per patient | 5,003 | 16 |
| hospital_daily_summary | One row per hospital per observed date | 6,711 | 14 |
| lab_test_trends | One row per test type per observed month | 78 | 12 |

### 10.1 Patient 360

Aggregate laboratory results by patient before joining patient, hospital and insurance data. LEFT JOIN preserves patients without tests or insurance. Missing test counts are converted to zero. Age is calculated in completed years.

```sql
with lab_summary as (
    select patient_id, count(*) as total_tests,
           count_if(upper(result_status) = 'ABNORMAL') as abnormal_tests,
           count_if(upper(result_status) = 'CRITICAL') as critical_tests,
           max(test_date) as last_test_date
    from {{ ref('lab_results') }}
    group by patient_id
)
select p.patient_id, coalesce(l.total_tests, 0) as total_tests
from {{ ref('patients') }} p
left join lab_summary l on p.patient_id = l.patient_id
```

The excerpt illustrates the grain-preserving join; the complete model includes demographic and hospital/insurance attributes.

### 10.2 Hospital Daily Summary

Group laboratory records by `hospital_id, test_date`. Calculate total tests, distinct patients, distinct active doctors, abnormal and critical counts and rates. Enrich with hospital name, city and state.

```sql
lag(total_tests) over (
    partition by hospital_id order by test_date
) as previous_day_total_tests
```

Volume change is calculated as `100 * (current - previous) / previous`, using `nullif` to avoid division by zero. LAG refers to the previous observed date, not necessarily the previous calendar day.

### 10.3 Laboratory Test Trends

Join laboratory records to the Silver calendar and aggregate by test type and month. Calculate abnormal and critical rates separately, then compare the abnormal rate with the previous observed month.

```sql
lag(abnormal_rate) over (
    partition by test_name order by year_month_key
) as previous_month_abnormal_rate
```

The month-over-month change is the difference between two percentage rates (percentage points), not relative percentage growth.

```powershell
dbt run --select gold
```

![Gold model execution](Assets/gold_model_execution.png)

![Gold row count validation](Assets/gold_row_count_validation.png)

## 11. Gold Data Quality and Reconciliation

Gold includes 23 generic tests and four singular tests. The latter validate composite grains and cross-layer totals.

| Singular test | Validation |
|---|---|
| unique_hospital_daily_summary | Unique hospital and date combination |
| unique_lab_test_trends | Unique test name, year and month combination |
| gold_patient_count_validation | Silver and Gold patient counts match |
| gold_lab_total_reconciliation | All three Gold test totals match Silver |

Example composite uniqueness test:

```sql
select hospital_id, test_date, count(*) as row_count
from {{ ref('hospital_daily_summary') }}
group by hospital_id, test_date
having count(*) > 1
```

The reconciliation test compares each Gold `sum(total_tests)` against the Silver `count(*)`. All four totals equal 8,248. This verifies aggregate volume conservation, not every individual metric formula.

![Gold reconciliation validation](Assets/gold_reconciliation_validation.png)

```powershell
dbt test --select gold
```

![Gold data quality tests](Assets/gold_data_quality_tests.png)

### Business KPI Validation

To further validate the Gold layer, key business metrics were
compared against the reference project's Databricks dashboard.

#### Reference Dashboard

![Reference Dashboard](Assets/KPI%20dashboard_ref.png)

#### SQL Validation

The following SQL query validates the core business metrics
directly from the three Gold reporting tables.

```sql
select
    count(*) as patient_count,
    count(distinct registered_hospital_id) as hospital_count,
    count(distinct insurance_provider_id) as provider_count,
    round(avg(age), 1) as average_age,
    sum(total_tests) as patient_360_total_tests,

    (
        select sum(total_tests)
        from doc_hospital.gold.hospital_daily_summary
    ) as hospital_daily_total_tests,

    (
        select sum(total_tests)
        from doc_hospital.gold.lab_test_trends
    ) as lab_trend_total_tests,

    sum(abnormal_tests) as abnormal_tests,
    sum(critical_tests) as critical_tests

from doc_hospital.gold.patient_360;
```

#### Validation Results

![Business KPI Validation 1](Assets/KPI%20validation1.png)

![Business KPI Validation 2](Assets/KPI%20validation2.png)

| Business KPI | Reference | Actual | Result |
|---|---:|---:|---|
| Patient Count | 5,003 | 5,003 | Match |
| Hospital Count | 50 | 50 | Match |
| Provider Count | 25 | 25 | Match |
| Average Age | 41.1 | 41.4 | Minor Difference |
| Patient 360 Total Tests | 8,248 | 8,248 | Match |
| Hospital Daily Total Tests | 8,248 | 8,248 | Match |
| Lab Trend Total Tests | 8,248 | 8,248 | Match |
| Abnormal Tests | 1,834 | 1,834 | Match |
| Critical Tests | 683 | 683 | Match |

Eight out of nine business KPIs exactly matched the reference
dashboard. The minor difference in average age (0.3 years)
is likely attributable to different execution dates and age
calculation methods.

Despite using a different implementation architecture,
the dbt-based solution successfully reproduced the core
business metrics of the reference project.

### Additional Business-Level Validation

Two business questions demonstrated using Databricks
Genie in the reference project were independently
validated using SQL against the dbt Gold models.

#### Which state has the highest number of patients?

![Patient Count by State](Assets/patient_count_by_state_validation.png)

Texas ranked first with 1,002 patients, followed by
California and Florida with 400 patients each,
matching the reference project.

#### Hospital-wise Lab Test Results Count

![Hospital Lab Test Count](Assets/hospital_lab_test_count_validation.png)

The top five hospitals and their lab test counts
matched the reference project, with Portland Care
Center ranking first at 186 tests.

Both queries confirmed consistent business-level
aggregation results between the two implementations.

## 12. End-to-End Execution and Repeatability

The pipeline is executed manually in dependency order: run `source_to_bronze`, then run dbt from the project directory. Do not rerun the source seed or incremental simulation notebooks for a no-change run.

```powershell
dbt build
```

The final build completed in 50.85 seconds: 2 incremental models, 7 table models and 60 data tests, with 69 successful results and zero errors.

![End-to-end dbt build](Assets/end_to_end_dbt_build.png)

The final row-count validation checked 13 business tables across all three layers:

```python
business_counts = {
    "hospitals": 51, "doctors": 502, "patients": 5003,
    "insurance_providers": 30, "lab_results": 8248
}
expected_counts = {
    "bronze": business_counts,
    "silver": business_counts,
    "gold": {"patient_360": 5003,
             "hospital_daily_summary": 6711, "lab_test_trends": 78}
}
for layer, tables in expected_counts.items():
    print(f"\n===== {layer.upper()} LAYER =====")
    for table, expected in tables.items():
        actual = spark.table(f"doc_hospital.{layer}.{table}").count()
        status = "PASS" if actual == expected else "FAIL"
        print(f"{table:<28} Expected: {expected:<6} Actual: {actual:<6} [{status}]")
```

![End-to-end idempotency validation](Assets/End-to-End%20Idempotency%20Validation.png)

All 13 row-count checks passed. Together with the dbt tests, this provides evidence of repeatable business row counts and key integrity. It does not establish byte-for-byte equality: FULL models refresh technical timestamps, and patient age depends on the execution date. The static calendar is excluded from the 13 business-table checks.

## 13. Repository Structure

```text
caresync/
├── Assets/                      # Validation screenshots
├── analyses/
├── macros/
│   └── schema.sql
├── models/
│   ├── sources.yml
│   ├── silver/
│   │   ├── hospitals.sql
│   │   ├── doctors.sql
│   │   ├── patients.sql
│   │   ├── insurance_providers.sql
│   │   ├── lab_results.sql
│   │   ├── calendar.sql
│   │   └── schema.yml
│   └── gold/
│       ├── patient_360.sql
│       ├── hospital_daily_summary.sql
│       ├── lab_test_trends.sql
│       └── schema.yml
├── tests/
│   ├── unique_hospital_daily_summary.sql
│   ├── unique_lab_test_trends.sql
│   ├── gold_patient_count_validation.sql
│   └── gold_lab_total_reconciliation.sql
├── dbt_project.yml
└── README.md
```

Databricks source initialization, ingestion and validation notebooks are maintained in the workspace; export them into the repository if reproducibility outside the workspace is required. Exclude local credentials, `.venv/`, `target/` and `logs/` from version control.

## 14. Design Decisions and Limitations

| Reference architecture | This implementation |
|---|---|
| PostgreSQL and cloud blob storage | Simulated Unity Catalog tables and volumes |
| ADF ingestion and orchestration | PySpark notebook and manual dbt execution |
| Azure SQL metadata and audit tables | dbt logs, tests and Delta history |
| Notebook-based Silver and Gold | Modular dbt SQL models |
| External cloud infrastructure | Databricks Free Edition |

The project deliberately focuses on ingestion, incremental transformation, data modeling and validation. Scheduled orchestration, centralized auditing, alerting, dashboards and Genie agents are potential extensions, not implemented deliverables.

Strict greater-than timestamp watermarks assume ordered changes and can miss late or equal-timestamp records. Production implementations should consider overlap windows, deduplication, explicit batch identifiers or CDC. Auto Loader tracks files, not business-key uniqueness across distinct files. Calendar week labels should use the ISO week-year if cross-year weekly reporting is required. The data is simulated and the project is not a production clinical system.

## 15. Project Summary

CareSync demonstrates a complete manually executed Medallion data pipeline with source-specific ingestion, FULL/MERGE/APPEND transformation strategies, a generated date dimension, three reporting marts, 60 automated data tests and cross-layer reconciliation of 8,248 laboratory records. The final build and row-count validation demonstrate successful repeatable execution within the tested dataset.

---

## 16. References & Acknowledgements

This project was inspired by the original CareSync Azure
Data Engineering Project by DataBeli.

- [Original GitHub Repository](https://github.com/databeli/caresync_azure_project)
- [Original YouTube Tutorial](https://www.youtube.com/watch?v=MFK7M9RS85I&list=PLShYG8gCK1IU&index=6&t=604s)

The original project uses Azure Data Factory, Azure SQL
Database, Azure Data Lake Storage and Databricks notebooks.

This implementation adapts the original business requirements
and Medallion Architecture using Databricks Free Edition,
Unity Catalog, Delta Lake, Auto Loader and dbt.

Key implementation differences include:

- Simulated source systems using Unity Catalog tables and volumes.
- Simplified Bronze ingestion without Azure Data Factory.
- dbt-based Silver and Gold transformations.
- FULL, incremental MERGE and incremental APPEND strategies.
- 60 automated data quality tests.
- Cross-layer metric reconciliation.
- End-to-end repeatability and row-count validation.

Special thanks to DataBeli for providing the original
project architecture, sample datasets and business requirements.