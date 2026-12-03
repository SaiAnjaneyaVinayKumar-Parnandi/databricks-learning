from pyspark import pipelines as dp
from pyspark.sql.window import Window
from pyspark.sql.functions import col
from pyspark.sql.types import DoubleType, IntegerType, DateType
import pyspark.sql.functions as F

# Bronze: streaming table fed by Auto Loader from the landing folder
@dp.table()
def bronze_sales():
    # return the Auto Loader stream with the two audit columns
    return spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv").option("header", "true").load("/Volumes/workspace/bronze/landing").withColumn("ingested_at", F.current_timestamp()).withColumn("source_file", F.col("_metadata.file_path"))

# Silver: typed, newest version per order, quality rules enforced
@dp.materialized_view()
@dp.expect_or_drop("valid_price", "unit_price IS NOT NULL")
@dp.expect("discount_known", "discount_pct IS NOT NULL")
def silver_sales():
    # read bronze_sales, cast the 5 columns, keep newest version per order, fill city
    silver_typed = spark.table("bronze_sales") \
        .withColumn("unit_price", col("unit_price").cast(DoubleType())) \
        .withColumn("quantity", col("quantity").cast(IntegerType())) \
        .withColumn("order_id", col("order_id").cast(IntegerType())) \
        .withColumn("order_date", col("order_date").cast(DateType())) \
	    .withColumn("discount_pct", col("discount_pct").cast(DoubleType()))
    
    # Rank each order's versions, newest first
    latest_first = Window.partitionBy("order_id").orderBy(F.col("ingested_at").desc())

    # Deduplicate on the business key
    silver_dedup = silver_typed \
    .withColumn("rank", F.row_number().over(latest_first)) \
    .filter("rank = 1") \
    .drop("rank")
    
    return silver_dedup.fillna("Unknown", ["city"])

# Gold: revenue and discount by city, built from Silver
@dp.materialized_view()
def gold_revenue_by_city():
    # group silver_sales by city: count orders, total revenue, total discount given
    return spark.table("silver_sales").groupBy("city").agg(F.count("order_id").alias("orders"), F.sum(F.col("quantity") * F.col("unit_price")).alias("revenue"), F.sum(F.col("quantity") * F.col("unit_price") * F.coalesce(F.col("discount_pct"), F.lit(0)) / 100).alias("discount_given"))