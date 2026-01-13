#!/usr/bin/env python3
"""
PySpark Job: Process Clickstream Data
Reads raw clickstream data from S3, transforms it, and writes to processed layer
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, date_format,
    count, countDistinct, sum as spark_sum,
    avg, max as spark_max, min as spark_min,
    window, expr, lit, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType
)
import sys

def create_spark_session():
    """Create Spark session with Glue catalog"""
    return SparkSession.builder \
        .appName("ProcessClickstream") \
        .config("hive.metastore.client.factory.class", 
                "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory") \
        .enableHiveSupport() \
        .getOrCreate()

def main(raw_bucket, processed_bucket, date_to_process=None):
    """Main processing logic"""
    
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    print("=" * 60)
    print("CLICKSTREAM PROCESSING JOB")
    print("=" * 60)
    
    # Define schema
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("page_url", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("browser", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("referrer", StringType(), True),
        StructField("event_timestamp", StringType(), True)
    ])
    
    # Read raw data
    input_path = f"s3://{raw_bucket}/clickstream/"
    print(f"📥 Reading from: {input_path}")
    
    df_raw = spark.read \
        .option("recursiveFileLookup", "true") \
        .json(input_path, schema=schema)
    
    raw_count = df_raw.count()
    print(f"📊 Raw records: {raw_count:,}")
    
    if raw_count == 0:
        print("⚠️  No data found. Exiting.")
        spark.stop()
        return
    
    # Transform data
    print("🔄 Transforming data...")
    
    df_processed = df_raw \
        .withColumn("event_ts", to_timestamp(col("event_timestamp"))) \
        .withColumn("event_date", date_format(col("event_ts"), "yyyy-MM-dd")) \
        .withColumn("event_hour", date_format(col("event_ts"), "HH")) \
        .withColumn("processed_at", current_timestamp()) \
        .filter(col("event_id").isNotNull()) \
        .filter(col("user_id").isNotNull()) \
        .dropDuplicates(["event_id"])
    
    processed_count = df_processed.count()
    print(f"✅ Processed records: {processed_count:,}")
    
    # Write to processed layer (partitioned by date)
    output_path = f"s3://{processed_bucket}/clickstream/"
    print(f"📤 Writing to: {output_path}")
    
    df_processed.write \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .parquet(output_path)
    
    print("✅ Clickstream data written successfully!")
    
    # Create session aggregations
    print("🔄 Creating session aggregations...")
    
    df_sessions = df_processed.groupBy("session_id", "user_id", "device_type", "country", "event_date") \
        .agg(
            spark_min("event_ts").alias("session_start"),
            spark_max("event_ts").alias("session_end"),
            count("*").alias("total_events"),
            countDistinct("page_url").alias("pages_viewed"),
            spark_sum(expr("CASE WHEN event_type = 'product_view' THEN 1 ELSE 0 END")).alias("products_viewed"),
            spark_sum(expr("CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END")).alias("add_to_cart"),
            spark_sum(expr("CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END")).alias("purchases")
        ) \
        .withColumn("session_duration_sec", 
                   (col("session_end").cast("long") - col("session_start").cast("long"))) \
        .withColumn("is_converted", col("purchases") > 0)
    
    sessions_output = f"s3://{processed_bucket}/sessions/"
    print(f"📤 Writing sessions to: {sessions_output}")
    
    df_sessions.write \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .parquet(sessions_output)
    
    # Print summary
    print("\n" + "=" * 60)
    print("📈 PROCESSING SUMMARY")
    print("=" * 60)
    print(f"Raw records read:     {raw_count:,}")
    print(f"Processed records:    {processed_count:,}")
    print(f"Sessions created:     {df_sessions.count():,}")
    
    # Show sample data
    print("\n📋 Sample processed data:")
    df_processed.select("event_id", "user_id", "event_type", "event_date").show(5, truncate=False)
    
    print("\n📋 Sample session data:")
    df_sessions.select("session_id", "total_events", "products_viewed", "purchases", "is_converted").show(5)
    
    spark.stop()
    print("✅ Job completed successfully!")

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: spark-submit process_clickstream.py <raw_bucket> <processed_bucket>")
        sys.exit(1)
    
    raw_bucket = sys.argv[1]
    processed_bucket = sys.argv[2]
    date_to_process = sys.argv[3] if len(sys.argv) > 3 else None
    
    main(raw_bucket, processed_bucket, date_to_process)
