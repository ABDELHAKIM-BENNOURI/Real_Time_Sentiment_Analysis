from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, desc
from pyspark.sql.types import StructType, StructField, StringType
import os

APP_NAME = "YouTubeTrendDetection"
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092')
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'youtube_comments')

def main():
    spark = SparkSession.builder \
        .appName(APP_NAME) \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("videoId", StringType(), True),
        StructField("authorName", StringType(), True),
        StructField("messageContent", StringType(), True),
        StructField("publishedAt", StringType(), True),
        StructField("channelId", StringType(), True)
    ])

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", TOPIC_NAME) \
        .load()

    df_parsed = df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")
        
    # Example Trend: count comments per author per 1 minute window
    # In a real AFCON scenario, we might extract hashtags or country names here.
    # For now, let's track the "Top Talkers".
    
    windowedCounts = df_parsed \
        .groupBy(window(col("publishedAt"), "1 minute", "30 seconds"), col("authorName")) \
        .count() \
        .orderBy(desc("count"))

    query = windowedCounts.writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime='10 seconds') \
        .start()

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
