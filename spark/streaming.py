from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, udf, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
import os
from sentiment_analysis import analyze_sentiment

# Configuration
APP_NAME = os.getenv('SPARK_APP_NAME', 'YouTubeSentimentAnalysis')
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092')
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'youtube_comments')

def main():
    spark = SparkSession.builder \
        .appName(APP_NAME) \
        .enableHiveSupport() \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # Define Schema for YouTube Comments
    schema = StructType([
        StructField("videoId", StringType(), True),
        StructField("authorName", StringType(), True),
        StructField("messageContent", StringType(), True),
        StructField("publishedAt", StringType(), True), # Ingested as String, cast later if needed
        StructField("channelId", StringType(), True)
    ])

    # Read from Kafka
    df_kafka = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", TOPIC_NAME) \
        .option("startingOffsets", "latest") \
        .load()

    # Parse JSON
    df_parsed = df_kafka.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    # Register UDF
    sentiment_udf = udf(analyze_sentiment, StringType())

    # Apply Sentiment Analysis
    df_processed = df_parsed.withColumn("sentiment", sentiment_udf(col("messageContent"))) \
                            .withColumn("processingTime", current_timestamp())

    # Write Stream to Console (Debugging)
    query_console = df_processed.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime='10 seconds') \
        .start()

    # Write Stream to Hive/HDFS
    # Note: Writing to Hive directly in structured streaming can be tricky with transactional tables.
    # A common pattern is writing to Parquet on HDFS, and having Hive External Table point to it.
    
    # --- LAYER 1: RAW DATA (Data Lake /raw) ---
    # Store raw Kafka messages (JSON + Metadata) for archiving/replay
    query_raw = df_kafka.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)", "timestamp") \
        .writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", "hdfs://namenode:8020/data/raw/youtube_comments") \
        .option("checkpointLocation", "hdfs://namenode:8020/tmp/checkpoint/raw_youtube_comments") \
        .trigger(processingTime='1 minute') \
        .start()

    # --- LAYER 2: PROCESSED DATA (Data Lake /processed) ---
    # Store structured, enriched data with sentiment for serving (Hive/Streamlit)
    query_processed = df_processed.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", "hdfs://namenode:8020/data/processed/youtube_comments") \
        .option("checkpointLocation", "hdfs://namenode:8020/tmp/checkpoint/processed_youtube_comments") \
        .trigger(processingTime='1 minute') \
        .start()

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
