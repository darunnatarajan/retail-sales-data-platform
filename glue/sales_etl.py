"""Glue ETL job: raw sales CSV -> cleaned, partitioned Parquet.

Cleans text columns, drops rows with a missing order/date/region or a
non-positive quantity, removes duplicate orders and adds total_amount.
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "RAW_PATH", "CURATED_PATH"])

glue_context = GlueContext(SparkContext())
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

raw = spark.read.option("header", True).csv(args["RAW_PATH"])

clean = (
    raw.withColumn("order_id", F.trim("order_id"))
    .withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
    .withColumn("customer_id", F.trim("customer_id"))
    .withColumn("region", F.initcap(F.trim("region")))
    .withColumn("channel", F.initcap(F.trim("channel")))
    .withColumn("category", F.trim("category"))
    .withColumn("product", F.trim("product"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
    .filter(F.col("order_id").isNotNull() & F.col("order_date").isNotNull())
    .filter(F.col("region").isNotNull() & (F.col("region") != ""))
    .filter(F.col("quantity") > 0)
    .dropDuplicates(["order_id"])
    .withColumn("total_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)"))
    .withColumn("order_year", F.year("order_date"))
    .withColumn("order_month", F.month("order_date"))
)

raw_count, clean_count = raw.count(), clean.count()
print(f"Raw rows: {raw_count} | Clean rows: {clean_count} | Rejected: {raw_count - clean_count}")

clean.write.mode("overwrite").partitionBy("order_year", "order_month").parquet(args["CURATED_PATH"])

job.commit()
