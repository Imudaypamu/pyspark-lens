"""Sample AWS Glue / PySpark job used to demo PySpark Lens. It deliberately contains anti-patterns."""
import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import *
from pyspark.sql.types import StringType

spark = SparkSession.builder.appName("sales-etl").getOrCreate()
spark.conf.set("fs.s3a.secret.key", "abcd1234EXAMPLEKEYabcd1234")

orders = spark.read.option("header", "true").option("inferSchema", "true").csv("s3://raw-bucket/orders/")
customers = spark.read.parquet("s3://raw-bucket/customers/")


@udf(returnType=StringType())
def normalize_country(c):
    return c.strip().upper() if c else None


orders = orders.select("*")
for c in ["amount", "tax", "discount"]:
    orders = orders.withColumn(c, col(c).cast("double"))

if orders.count() == 0:
    raise SystemExit("no data")

enriched = orders.join(customers, "customer_id").withColumn("country", normalize_country(col("country")))
enriched.cache()

print(enriched.distinct().count())
rank_window = Window.orderBy(col("amount").desc())
ranked = enriched.withColumn("rank", row_number().over(rank_window))

for row in ranked.collect():
    print(row)

ranked.show()
ranked.repartition(1).write.parquet("s3://curated-bucket/sales/")
