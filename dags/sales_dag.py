# AMAÇ: Airflow dört adımı her gün sırayla başlatır, bir adım patlarsa durur, sonrakiler çalışmaz.
# 1. Glue: temizle
# 2. Athena: processed dolu mu
# 3. dbt run: özetle
# 4. dbt test: doğrula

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
    )

    @task
    def check_processed():
        athena_hook = AthenaSQLHook(aws_conn_id="aws_default")
        processed_sayim = athena_hook.get_first(
            "select count(*) from aws_product_p.product_aws_procesed"
        )

        rejected_sayim = athena_hook.get_first('select count(*) from aws_product_p.reject_table'
    
        )

        raw_sayim = athena_hook.get_first('select count(*) from aws_product_p.raw_sales')

        if processed_sayim[0] == 0:
            raise ValueError("processed is empty")

        if processed_sayim[0] + rejected_sayim[0] != raw_sayim[0]:
              raise ValueError('some data lost raw is not equal addition of rejected and processed ')


    # 2. durum (sonra): raw != processed + rejected ise dur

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

    run_glue_job >> check_processed() >> run_dbt >> test_dbt