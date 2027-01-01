# AWS Sales Pipeline

A shop owner wants to see how many units of each product were sold on each day.
The raw sales file cannot be trusted directly: it contains null values, duplicates,
conflicting rows, invalid quantities and products outside the catalog.
This pipeline cleans the file and builds a daily sales summary.

## Architecture

```
Airflow (daily): run_glue_job -> update_partitions -> validate_glue_output -> run_dbt -> test_dbt

CSV -> S3 raw/ -> AWS Glue (PySpark) -> S3 processed/ -> Athena -> dbt (sales_summary)
                                     -> S3 rejected/  (with reject_reason)
```

## Data quality

| Reject reason | Rule | Rows with this reason |
|---|---|---|
| null_value | order_id or product_id is null | 2 |
| invalid_quantity | quantity is null or less than 1 | 5 |
| out_of_catalog | product_id is not in the catalog | 3 |
| conflict | same order and product, different values | 2 |
| exact_duplicate | identical row, one is kept | 4 |

Row counts match: 38 raw = 25 processed + 13 rejected. Airflow makes the same check on every run.
Completely empty lines in the CSV are not counted.

A row can break more than one rule. It is still one row in the rejected table, with all
reasons joined, for example `invalid_quantity and out_of_catalog`. That is why the table
above adds up to 16 reasons, but only 13 rows are rejected.

### Counting bugs fixed

| Test case | Before | After |
|---|---|---|
| Same row 3 times | 1 of 2 extra copies rejected, one sale counted twice | both extra copies rejected |
| One row breaks two rules | rejected twice | rejected once, two reasons |
| product_id is empty | rejected twice | rejected once, two reasons |

The first bug kept the total correct (25 + 8 = 33), so the row count check could not see it.
With the other two, 37 raw rows became 40.

## Design decisions

- **Raw data is never changed by the pipeline.** If a rule turns out to be wrong,
  the job can be fixed and run again from raw.
- **Bad rows are rejected, not deleted.** The reason is stored, so they can be checked later.
- **Every raw row gets a copy number.** Identical rows get 1, 2, 3. Number 1 is kept, the rest are
  rejected. The number also shows whether two reasons belong to the same row or to two copies.
- **Conflicts: both rows are rejected.** There is no way to know which quantity is correct.
  Exact duplicates carry no such risk, so one is kept.
- **Processed and rejected data are partitioned by `order_date`.** Glue overwrites only the days
  that are in the new file (dynamic partition overwrite). Older days stay as they are.
- **The summary is a view.** The data is small and the view is always up to date.
  With large data or frequent reads I would switch to a table.

## Airflow

Airflow starts the five steps in order every day. If one step fails, the next ones do not start.

- **Wait for Glue.** The check must run after the Glue job finishes, otherwise it reads yesterday's data.
- **update_partitions** runs `MSCK REPAIR TABLE` on the raw, processed and rejected tables.
  Without it, Athena does not see the folder of a new day.
- **validate_glue_output** counts only the days that exist in raw. It stops the pipeline before dbt if:
  - today's raw file has no rows
  - processed is empty
  - raw != processed + rejected (rows were lost or added in Glue)
- dbt tests check the summary table. This check is earlier: it checks the Glue step itself.
- AWS keys are not in the code. They are stored in an Airflow connection.

A normal run, all five steps succeed:

![Successful DAG run](docs/dag_success.png)

### Failure test: empty input file

First version, with a single raw file. I replaced the raw CSV with a file that only had a header row and triggered the DAG.

| Step | Result |
|---|---|
| run_glue_job | Success, an empty file is not an error for Glue |
| update_partitions | Success, there is no new day to add |
| validate_glue_output | Failed: `ValueError: processed is empty` |
| run_dbt, test_dbt | Upstream Failed, they never started |

![DAG run with an empty file](docs/dag_empty_file.png)

The row count check alone would pass here (0 = 0 + 0), so the empty table is checked separately.

### Empty file after backfill

After backfill, raw keeps the files of all days. An empty file then adds nothing to the total
(38 + 0 = 38), so the two older checks still passed and nobody would notice it.

The check now also counts the rows that arrived on the run date (`ingest_date`). Blank lines are not counted.

| Run date | Rows that arrived | Result |
|---|---|---|
| 2026-12-30 | 1 | passed |
| 2027-01-02 (header only) | 0 | Failed: `ValueError: raw file for 2027-01-02 has no rows` |

The test also showed that `MSCK REPAIR TABLE` can succeed without adding a new day when the IAM user
has no permission for that table. I check the result with `SHOW PARTITIONS`, not only the task status.

### Report protection: history survives an empty file

The first version overwrote all of processed/ on every run. With an empty file the pipeline
stopped, but the shop owner still saw an empty report, because Glue had already deleted the old data.

| Empty file arrives | Before | Now |
|---|---|---|
| Pipeline stops before dbt | yes | yes |
| Rows behind the report | 0 | 24, all previous days |

After I restored the valid file, all five steps succeeded and the report still had 24 rows,
so running the same file again does not create duplicates.

## Backfill: late-arriving sales

**Problem:** Some sales arrive days after they happened. A sale from 17 December arrived in a file
on 30 December, so the 17 December report was incomplete (11 rows instead of 12).

**Solution:** Raw data is the source of truth. Files are stored by arrival day
(`raw/ingest_date=YYYY-MM-DD/`), processed data by sales day (`order_date`). Airflow sends the
arrival day to the Glue job. The job finds the sales days inside that file and rebuilds only those days.

**Safeguard:** Writing only the new row with `overwrite` would delete the existing 11 rows.
The job therefore reads the affected days from all raw files and writes old and new rows together.
Running it twice gives the same result.

| Sales day | Before | After |
|---|---|---|
| 2026-12-17 | 11 rows | 12 rows |
| 2026-12-18 | 13 rows | 13 rows |

## Athena

Three external tables point to the S3 folders: `raw_sales` (raw/), `processed_sales`
(processed/) and `reject_table` (rejected/). They are created once with DDL. Athena stores
no data, it reads the files directly from S3. `processed_sales` and `reject_table` are
partitioned by `order_date`, `raw_sales` by `ingest_date`.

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
2. Upload `sales.csv` to `raw/ingest_date=YYYY-MM-DD/` (the arrival day) and `products.csv` (the catalog, already in this repo) to `reference/`
3. Trigger the Airflow DAG `sales_pipeline` for the same date

## Limitations and next steps

- No alert when a step fails
- No dashboard on top of the summary

The data is synthetic, with errors added on purpose to test the reject rules.