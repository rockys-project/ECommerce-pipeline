from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, IntegerType, DoubleType, TimestampType

schema = StructType() \
    .add("order_id", StringType()) \
    .add("user_id", StringType()) \
    .add("timestamp", TimestampType()) \
    .add("product_id", StringType()) \
    .add("product_name", StringType()) \
    .add("category", StringType()) \
    .add("quantity", IntegerType()) \
    .add("price_per_unit", DoubleType()) \
    .add("payment_method", StringType()) \
    .add("delivery_postcode", StringType()) \
    .add("status", StringType()) \
    .add("channel", StringType())

spark = SparkSession.builder \
    .appName("KafkaToIceberg") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "hadoop") \
    .config("spark.sql.catalog.local.warehouse", "/app/warehouse") \
    .getOrCreate()

# Set log level
spark.sparkContext.setLogLevel("WARN")

raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "host.docker.internal:9092") \
    .option("subscribe", "order_lines") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .option("maxOffsetsPerTrigger", "1000") \
    .load()

json_df = raw_df.selectExpr("CAST(value AS STRING) as json") \
    .select(from_json("json", schema).alias("data")) \
    .select("data.*")

query = json_df.writeStream \
    .format("iceberg") \
    .outputMode("append") \
    .option("checkpointLocation", "/app/checkpoints/order_lines/") \
    .trigger(processingTime="10 seconds") \
    .toTable("local.order_lines")

query.awaitTermination()