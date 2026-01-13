#!/usr/bin/env python3
"""
PySpark Job: Process Transaction Data
Reads raw transaction data, transforms it, creates aggregations
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, date_format, explode,
    count, countDistinct, sum as spark_sum,
    avg, max as spark_max, min as spark_min,
    round as spark_round, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, ArrayType, TimestampType
)
import sys

def create_spark_session():
    """Create Spark session"""
    return SparkSession.builder \
        .appName("ProcessTransactions") \
        .config("hive.metastore.client.factory.class", 
                "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory") \
        .enableHiveSupport() \
        .getOrCreate()

def main(raw_bucket, processed_bucket, curated_bucket):
    """Main processing logic"""
    
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    print("=" * 60)
    print("TRANSACTION PROCESSING JOB")
    print("=" * 60)
    
    # Define schema for items array
    items_schema = ArrayType(StructType([
        StructField("product_id", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("item_total", DoubleType(), True)
    ]))
    
    # Full transaction schema
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("items", items_schema, True),
        StructField("subtotal", DoubleType(), True),
        StructField("discount", DoubleType(), True),
        StructField("tax", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("status", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("transaction_timestamp", StringType(), True)
    ])
    
    # Read raw data
    input_path = f"s3://{raw_bucket}/transactions/"
    print(f"📥 Reading from: {input_path}")
    
    df_raw = spark.read \
        .option("recursiveFileLookup", "true") \
        .json(input_path, schema=schema)
    
    raw_count = df_raw.count()
    print(f"📊 Raw transactions: {raw_count:,}")
    
    if raw_count == 0:
        print("⚠️  No data found. Exiting.")
        spark.stop()
        return
    
    # Transform transactions
    print("🔄 Transforming transactions...")
    
    df_transactions = df_raw \
        .withColumn("transaction_ts", to_timestamp(col("transaction_timestamp"))) \
        .withColumn("transaction_date", date_format(col("transaction_ts"), "yyyy-MM-dd")) \
        .withColumn("transaction_hour", date_format(col("transaction_ts"), "HH")) \
        .withColumn("processed_at", current_timestamp()) \
        .filter(col("transaction_id").isNotNull()) \
        .dropDuplicates(["transaction_id"])
    
    # Write processed transactions
    output_path = f"s3://{processed_bucket}/transactions/"
    print(f"📤 Writing transactions to: {output_path}")
    
    df_transactions.write \
        .mode("overwrite") \
        .partitionBy("transaction_date") \
        .parquet(output_path)
    
    # Explode items for product-level analysis
    print("🔄 Creating product-level data...")
    
    df_items = df_transactions \
        .select(
            "transaction_id", "user_id", "transaction_date",
            "country", "status", explode("items").alias("item")
        ) \
        .select(
            "transaction_id", "user_id", "transaction_date", "country", "status",
            col("item.product_id"),
            col("item.product_name"),
            col("item.category"),
            col("item.quantity"),
            col("item.unit_price"),
            col("item.item_total")
        )
    
    items_output = f"s3://{processed_bucket}/transaction_items/"
    df_items.write \
        .mode("overwrite") \
        .partitionBy("transaction_date") \
        .parquet(items_output)
    
    # Create daily aggregations (curated layer)
    print("🔄 Creating daily aggregations...")
    
    df_daily = df_transactions \
        .filter(col("status") == "completed") \
        .groupBy("transaction_date") \
        .agg(
            count("*").alias("total_transactions"),
            countDistinct("user_id").alias("unique_customers"),
            spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
            spark_round(avg("total_amount"), 2).alias("avg_order_value"),
            spark_round(spark_sum("discount"), 2).alias("total_discounts"),
            spark_round(avg("discount"), 2).alias("avg_discount")
        ) \
        .orderBy("transaction_date")
    
    daily_output = f"s3://{curated_bucket}/daily_sales/"
    print(f"📤 Writing daily metrics to: {daily_output}")
    
    df_daily.write \
        .mode("overwrite") \
        .parquet(daily_output)
    
    # Create product aggregations
    print("🔄 Creating product aggregations...")
    
    df_products = df_items \
        .filter(col("status") == "completed") \
        .groupBy("product_id", "product_name", "category") \
        .agg(
            count("*").alias("times_sold"),
            spark_sum("quantity").alias("total_quantity"),
            spark_round(spark_sum("item_total"), 2).alias("total_revenue"),
            countDistinct("user_id").alias("unique_buyers")
        ) \
        .orderBy(col("total_revenue").desc())
    
    products_output = f"s3://{curated_bucket}/product_analytics/"
    df_products.write \
        .mode("overwrite") \
        .parquet(products_output)
    
    # Print summary
    print("\n" + "=" * 60)
    print("📈 PROCESSING SUMMARY")
    print("=" * 60)
    
    completed_count = df_transactions.filter(col("status") == "completed").count()
    total_revenue = df_transactions.filter(col("status") == "completed") \
        .agg(spark_sum("total_amount")).collect()[0][0] or 0
    
    print(f"Raw transactions:     {raw_count:,}")
    print(f"Completed:            {completed_count:,}")
    print(f"Total revenue:        ${total_revenue:,.2f}")
    
    print("\n📋 Daily Sales Summary:")
    df_daily.show(10, truncate=False)
    
    print("\n📋 Top Products:")
    df_products.show(10, truncate=False)
    
    spark.stop()
    print("✅ Job completed successfully!")

if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("Usage: spark-submit process_transactions.py <raw_bucket> <processed_bucket> <curated_bucket>")
        sys.exit(1)
    
    raw_bucket = sys.argv[1]
    processed_bucket = sys.argv[2]
    curated_bucket = sys.argv[3]
    
    main(raw_bucket, processed_bucket, curated_bucket)
