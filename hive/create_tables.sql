CREATE DATABASE IF NOT EXISTS social_data;
USE social_data;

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
LOCATION 'hdfs://namenode:9000/user/hive/warehouse/youtube_comments';

-- Query validation
SELECT * FROM youtube_comments LIMIT 10;
