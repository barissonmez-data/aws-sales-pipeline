import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import col, lit, row_number, collect_list, concat_ws, sort_array
from pyspark.sql.window import Window
from datetime import date

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'process_date'])

glueContext = GlueContext(SparkContext.getOrCreate())
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)


def parse_date(process_date):
    try:
        parsed_date = date.fromisoformat(process_date)
    except ValueError as error:
        raise ValueError(error)
    return parsed_date


target_date = parse_date(args['process_date'])

# 1. satislari oku
sales_path = 's3://aws-sales-project-data-eng/raw/ingest_date=*/sales.csv'
sales_df = spark.read.csv(sales_path, header=True, inferSchema=True,ignoreLeadingWhiteSpace=True, ignoreTrailingWhiteSpace=True)
sales_df = sales_df.withColumn('order_date', col('order_date').cast('date'))
ingest_path = f's3://aws-sales-project-data-eng/raw/ingest_date={target_date}/sales.csv'
ingest_df =  spark.read.csv(ingest_path , header=True , inferSchema=True,ignoreLeadingWhiteSpace=True, ignoreTrailingWhiteSpace=True)
ingest_df = ingest_df.withColumn('order_date', col('order_date').cast('date'))
sales_days_df = ingest_df.select('order_date').dropDuplicates()

# 2. katalogu oku
catalog_path = 's3://aws-sales-project-data-eng/reference/products.csv'
catalog_df = spark.read.csv(catalog_path, header=True, inferSchema=True,ignoreLeadingWhiteSpace=True, ignoreTrailingWhiteSpace=True)

# 3. numara ver: ayni satirin kacinci kopyasi
daily_sales_df = sales_days_df.join(sales_df, on='order_date', how='inner')
sale_cols = ['product_id', 'order_id', 'quantity', 'order_date']
row_cols = sale_cols + ['no']
w = Window.partitionBy(sale_cols).orderBy('order_id')
numbered_df = daily_sales_df.withColumn('no', row_number().over(w))

# 4. sebepleri bul: her kural takilan satiri ve sebebini verir
# katalog disi
catalog_rows = numbered_df.join(catalog_df, on='product_id', how='left_anti')
rej_catalog = catalog_rows.select(row_cols).withColumn('reject_reason', lit('out_of_catalog'))

# adet bos veya 1'den kucuk
quantity_rows = numbered_df.filter((col('quantity') < 1) | (col('quantity').isNull()))
rej_quantity = quantity_rows.select(row_cols).withColumn('reject_reason', lit('invalid_quantity'))

# siparis/urun bos
null_rows = numbered_df.filter((col('order_id').isNull()) | (col('product_id').isNull()))
rej_null = null_rows.select(row_cols).withColumn('reject_reason', lit('null_value'))

# conflict (ayni siparis+urun, farkli bilgi)
sales_unique_df = sales_df.dropDuplicates(sale_cols)
conflict_orders = sales_unique_df.groupBy('order_id', 'product_id').count().filter(col('count') > 1)
conflict_rows = numbered_df.join(conflict_orders, on=['order_id', 'product_id'], how='inner')
rej_conflict = conflict_rows.select(row_cols).withColumn('reject_reason', lit('conflict'))

# birebir kopya (no 1 kalir, fazlasi reject)
exact_rows = numbered_df.filter(col('no') > 1)
rej_exact = exact_rows.select(row_cols).withColumn('reject_reason', lit('exact_duplicate'))

# 5. ayni satirin sebeplerini birlestir: 4 kolon + no ayniysa tek satir
all_reasons = rej_null.union(rej_catalog).union(rej_conflict).union(rej_quantity).union(rej_exact)
rejected_rows = all_reasons.groupBy(row_cols).agg(
    concat_ws(' and ', sort_array(collect_list('reject_reason'))).alias('reject_reason')
)

# 6. karar: sebebi olan rejected, sebebi olmayan processed
rejected_table = rejected_rows.select(sale_cols + ['reject_reason'])
processed_table = numbered_df.select(row_cols).exceptAll(rejected_rows.select(row_cols)).select(sale_cols)

processed_table.printSchema()
# 7. S3'e yaz
processed_table.write.mode('overwrite').option('partitionOverwriteMode','dynamic').partitionBy('order_date').format('parquet').save('s3://aws-sales-project-data-eng/processed/')
rejected_table.write.mode('overwrite').option('partitionOverwriteMode','dynamic').partitionBy('order_date').format('parquet').save('s3://aws-sales-project-data-eng/rejected/')

job.commit()