FROM apache/spark-py:latest

USER root
RUN pip install duckdb pyarrow

WORKDIR /app
RUN mkdir -p /app/spark_jars /app/warehouse /app/checkpoints

COPY sparkToIceberg.py /app/
COPY spark-jars/ /app/spark_jars/

# Add Kafka package
CMD ["/opt/spark/bin/spark-submit", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1", \
     "--jars", "/app/spark_jars/iceberg-spark-runtime-3.4_2.12-1.4.3.jar", \
     "--conf", "spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog", \
     "--conf", "spark.sql.catalog.local.type=hadoop", \
     "--conf", "spark.sql.catalog.local.warehouse=/app/warehouse", \
     "/app/sparkToIceberg.py"]