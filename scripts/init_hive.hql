CREATE EXTERNAL TABLE IF NOT EXISTS youtube_comments (
    videoId STRING,
    authorName STRING,
    messageContent STRING,
    publishedAt STRING,
    channelId STRING,
    sentiment STRING,
    processingTime TIMESTAMP
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/processed/youtube_comments';
