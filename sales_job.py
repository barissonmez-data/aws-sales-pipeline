import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import col, lit

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
glueContext = GlueContext(SparkContext.getOrCreate())
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# 1. satislari oku
sales_path = 's3://aws-sales-project-data-eng/raw/sales.csv'
sales_df = spark.read.csv(sales_path, header=True, inferSchema=True)

# 2. katalogu oku
catalog_path = 's3://aws-sales-project-data-eng/reference/products.csv'
catalog_df = spark.read.csv(catalog_path, header=True, inferSchema=True)

# 3. reject: katalog disi
catalog_rows = sales_df.join(catalog_df, on='product_id', how='left_anti')
rej_catalog = catalog_rows.withColumn('reject_reason', lit('out_of_catalog'))

# reject: adet bos veya <= 0
quantity_rows = sales_df.filter((col('quantity') <= 0) | (col('quantity').isNull()))
rej_quantity = quantity_rows.withColumn('reject_reason', lit('invalid_quantity'))

# reject: siparis/urun bos
null_rows = sales_df.filter((col('order_id').isNull()) | (col('product_id').isNull()))
rej_null = null_rows.withColumn('reject_reason', lit('null_value'))

# reject: conflict (ayni siparis+urun, farkli bilgi)
sales_unique_df = sales_df.dropDuplicates(['product_id', 'order_id', 'quantity', 'order_date'])  # +date
conflict_orders = sales_unique_df.groupBy('order_id', 'product_id').count().filter(col('count') > 1)
conflict_rows = conflict_orders.join(sales_unique_df, on=['order_id', 'product_id'], how='inner')
rej_conflict = conflict_rows.select('product_id', 'order_id', 'quantity', 'order_date').withColumn('reject_reason', lit('conflict'))  # +date

# reject: birebir kopya
exact_rows = sales_df.groupBy('order_id', 'product_id', 'quantity', 'order_date').count().filter(col('count') > 1)  # +date
rej_exact = exact_rows.select('product_id', 'order_id', 'quantity', 'order_date').withColumn('reject_reason', lit('exact_duplicate'))  # +date

# 4. reject parcalarini birlestir
rejected_table = rej_null.union(rej_catalog).union(rej_conflict).union(rej_quantity).union(rej_exact)

# 5. processed = satislar - rejected
processed_table = sales_df.exceptAll(rejected_table.select('product_id', 'order_id', 'quantity', 'order_date'))  # +date

processed_table.printSchema()
# 6. S3'e yaz
processed_table.write.mode('overwrite').format('parquet').save('s3://aws-sales-project-data-eng/processed/')
rejected_table.write.mode('overwrite').format('parquet').save('s3://aws-sales-project-data-eng/rejected/')

job.commit()