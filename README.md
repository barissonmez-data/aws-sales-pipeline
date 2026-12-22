# AWS Sales Pipeline

A shop owner wants to see how many units of each product were sold on each day.
The raw sales file cannot be trusted directly: it contains null values, duplicates,
conflicting rows, invalid quantities and products outside the catalog.
This pipeline cleans the file and builds a daily sales summary.

## Architecture

```
Airflow (daily): run_glue_job -> validate_glue_output -> run_dbt -> test_dbt

CSV -> S3 raw/ -> AWS Glue (PySpark) -> S3 processed/ -> Athena -> dbt (sales_summary)
                                     -> S3 rejected/  (with reject_reason)
```

## Data quality

| Reject reason | Rule | Rows |
|---|---|---|
| null_value | order_id or product_id is null | 1 |
| invalid_quantity | quantity is null or <= 0 | 2 |
| out_of_catalog | product_id is not in the catalog | 1 |
| conflict | same order and product, different values | 2 |
| exact_duplicate | identical row, one is kept | 1 |

Row counts match: 30 raw = 23 processed + 7 rejected (checked on every run by Airflow).

## Design decisions

- **Raw data is never changed by the pipeline.** If a rule turns out to be wrong,
  the job can be fixed and run again from raw.
- **Bad rows are rejected, not deleted.** The reason is stored, so they can be checked later.
- **Conflicts: both rows are rejected.** There is no way to know which quantity is correct.
  Exact duplicates carry no such risk, so one is kept.
- **The summary is a view.** The data is small and the view is always up to date.
  With large data or frequent reads I would switch to a table.

## Airflow

Airflow starts the four steps in order every day. If one step fails, the next ones do not start.

- **Wait for Glue.** The check must run after the Glue job finishes, otherwise it reads yesterday's data.
- **validate_glue_output** stops the pipeline before dbt if:
  - processed is empty
  - raw != processed + rejected (rows were lost or added in Glue)
- dbt tests check the summary table. This check is earlier: it checks the Glue step itself.
- AWS keys are not in the code. They are stored in an Airflow connection.

A normal run, all four steps succeed:

![Successful DAG run](docs/dag_success.png)

### Failure test: empty input file

I replaced the raw CSV with a file that only had a header row and triggered the DAG.

| Step | Result |
|---|---|
| run_glue_job | Success, an empty file is not an error for Glue |
| validate_glue_output | Failed: `ValueError: processed is empty` |
| run_dbt, test_dbt | Upstream Failed, they never started |

![DAG run with an empty file](docs/dag_empty_file.png)

The row count check alone would pass here (0 = 0 + 0), so the empty table is checked separately.

## Athena

Three external tables point to the S3 folders: `raw_sales` (raw/), `product_aws_procesed`
(processed/) and `reject_table` (rejected/). They are created once with DDL. Athena stores
no data, it reads the files directly from S3.

## dbt

- `sales_summary`: one row per product and day
- 5 tests: `not_null` on 3 columns, positive totals, unique product + day

Example output (part of one run, quantities are random so totals change with a new file):

| urun (product) | gun (day) | toplam (units) | sayi (rows) |
|---|---|---|---|
| 2 | 2026-12-17 | 5 | 2 |
| 2 | 2026-12-18 | 6 | 3 |
| 3 | 2026-12-17 | 8 | 3 |
| 3 | 2026-12-18 | 9 | 3 |

## Setup

- AWS region: `eu-north-1`
- S3 bucket: `aws-sales-project-data-eng` (`raw/`, `reference/`, `processed/`, `rejected/`, `sales_query/`, `dbt_tables/`)
- Glue job: `sales_job` (script: `sales_job.py`)
- Athena database: `aws_product_p`
- Airflow connections: `aws_default` (IAM user keys), `athena_default` (region, `s3_staging_dir`, workgroup)
- dbt: installed in a separate venv inside the Airflow container, profile in `dags/dbt_profiles/`

## How to run

1. `python uret_csv.py`
2. Upload `sales.csv` to `raw/` and `products.csv` (the catalog, already in this repo) to `reference/`
3. Trigger the Airflow DAG `sales_pipeline`

## Limitations and next steps

- Each new file overwrites the previous one in raw, so there is no history
- If the input is empty, the pipeline stops, but the summary view still shows no rows,
  because Glue has already overwritten processed/
- No alert when a step fails
- No dashboard on top of the summary

The data is synthetic, with errors added on purpose to test the reject rules.