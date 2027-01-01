# AMAÇ: Airflow beş adımı her gün sırayla başlatır, bir adım patlarsa durur, sonrakiler çalışmaz.
# 1. Glue: temizle
# 2. Athena: yeni günleri listeye ekle
# 3. Athena: gelen günler için processed dolu mu, raw = processed + rejected mi
# 4. dbt run: özetle
# 5. dbt test: doğrula

from datetime import datetime
from airflow import DAG
from airflow.decorators import task
from airflow.providers.amazon.aws.hooks.athena_sql import AthenaSQLHook
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.standard.operators.bash import BashOperator

DBT = "/opt/airflow/dbt312/bin/dbt"
DBT_AYAR = (
    " --select sales_summary"
    " --project-dir /opt/airflow/dags/aws_sales_dbt"
    " --profiles-dir /opt/airflow/dags/dbt_profiles"
    " --target-path /tmp/dbt_target --log-path /tmp/dbt_logs"
)
# key burada değil, çalışırken Airflow bağlantısından gelir
DBT_KIMLIK = {
    "AWS_ACCESS_KEY_ID": "{{ conn.aws_default.login }}",
    "AWS_SECRET_ACCESS_KEY": "{{ conn.aws_default.password }}",
}

with DAG(
    dag_id="sales_pipeline",
    start_date=datetime(2026, 12, 21),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
) as dag:

    run_glue_job = GlueJobOperator(
        task_id="run_glue_job",
        job_name="sales_job",
        region_name="eu-north-1",
        wait_for_completion=True,
        script_args={'--process_date':'{{ds}}'}
    )

    @task
    def update_partitions():
        athena_hook = AthenaSQLHook(aws_conn_id="aws_default")
        athena_hook.run("msck repair table aws_product_p.processed_sales")
        athena_hook.run("msck repair table aws_product_p.reject_table")
        athena_hook.run("msck repair table aws_product_p.raw_sales")


    @task
    def validate_glue_output(ds=None):
        athena_hook = AthenaSQLHook(aws_conn_id="aws_default")
        # sadece raw_sales'taki günler sayılır, eski günler karışmaz
        processed_sayim = athena_hook.get_first(
            "select count(*) from aws_product_p.processed_sales"
            " where order_date in (select date(order_date) from aws_product_p.raw_sales)"
        )
        rejected_sayim = athena_hook.get_first(
            "select count(*) from aws_product_p.reject_table"
            " where order_date in (select date(order_date) from aws_product_p.raw_sales)"
        )


        current_sayim  = athena_hook.get_first(
            f"select count(*) from aws_product_p.raw_sales"
            f" where ingest_date = date '{ds}'"
            " and (product_id is not null or order_date is not null"
            " or quantity is not null or order_id is not null)"
        )

        if current_sayim[0] == 0:
            raise ValueError(f"raw file for {ds} has no rows")

        raw_sayim = athena_hook.get_first(
            "select count(*) from aws_product_p.raw_sales"
            " where product_id is not null or order_date is not null"
            " or quantity is not null or order_id is not null"
        )

        
    

        if processed_sayim[0] == 0:
            raise ValueError("processed is empty")

        if processed_sayim[0] + rejected_sayim[0] != raw_sayim[0]:
            raise ValueError("some data lost: raw is not equal to processed + rejected")

    run_dbt = BashOperator(
        task_id="run_dbt",
        bash_command=DBT + " run" + DBT_AYAR,
        env=DBT_KIMLIK,
        append_env=True,
    )

    test_dbt = BashOperator(
        task_id="test_dbt",
        bash_command=DBT + " test" + DBT_AYAR,
        env=DBT_KIMLIK,
        append_env=True,
    )

    run_glue_job >> update_partitions() >> validate_glue_output() >> run_dbt >> test_dbt