import os
import json
import time
import re
import argparse
import threading
from googleapiclient.discovery import build
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ===========================
# CONFIGURATION
# ===========================
API_KEY = os.getenv('YOUTUBE_API_KEY')
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'youtube_comments')

# Détecte si on est dans Docker (variable d'environnement présente)
IN_DOCKER = os.getenv('IN_DOCKER', '0') == '1'

# Choisit le broker Kafka selon l'environnement
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092' if IN_DOCKER else 'localhost:29092')


# ===========================
# FUNCTIONS
# ===========================
def get_video_id(url):
    """Extracts video ID from a YouTube URL"""
    patterns = [
        r"(?:v=|\/)([0-9A-Za-z_-]{11}).*",
        r"youtu\.be\/([0-9A-Za-z_-]{11})"
    ]
    for pattern in patterns:
        match = re.search(pattern, url)
        if match:
            return match.group(1)
    return url  # Return original if no match (assume it is the ID)


def get_live_chat_id(youtube, video_id):
    """Retrieves the liveChatId for a given video ID"""
    try:
        response = youtube.videos().list(
            part='liveStreamingDetails',
            id=video_id
        ).execute()

        items = response.get('items', [])
        if not items:
            print(f"[{video_id}] Video not found.")
            return None

        live_details = items[0].get('liveStreamingDetails', {})
        live_chat_id = live_details.get('activeLiveChatId')

        if not live_chat_id:
            print(f"[{video_id}] Video does not have an active live chat.")
            return None

        return live_chat_id
    except Exception as e:
        print(f"[{video_id}] Error getting Live Chat ID: {e}")
        return None


def poll_chat(youtube, video_id, live_chat_id, producer):
    """Polls chat messages for a specific video and sends to Kafka"""
    print(f"[{video_id}] Starting ingestion for Chat ID: {live_chat_id}")
    next_page_token = None

    while True:
        try:
            request = youtube.liveChatMessages().list(
                liveChatId=live_chat_id,
                part='snippet,authorDetails',
                pageToken=next_page_token
            )
            response = request.execute()

            messages = response.get('items', [])
            for msg in messages:
                snippet = msg.get('snippet', {})
                author = msg.get('authorDetails', {})
                
                content = snippet.get('displayMessage')
                
                # N'envoyer à Kafka que s'il y a un message textuel
                if content:
                    data = {
                        'videoId': video_id,
                        'authorName': author.get('displayName', 'Unknown'),
                        'messageContent': content,
                        'publishedAt': snippet.get('publishedAt'),
                        'channelId': author.get('channelId')
                    }
                    producer.send(TOPIC_NAME, data)
                    print(f"[{video_id}] Sent: {data['messageContent']}")

            MIN_POLL_INTERVAL = 10.0
            next_page_token = response.get('nextPageToken')
            api_polling_interval = response.get('pollingIntervalMillis', 1000) / 1000.0
            time.sleep(max(MIN_POLL_INTERVAL, api_polling_interval))

        except Exception as e:
            print(f"[{video_id}] Error fetching messages: {e}")
            time.sleep(5)


# ===========================
# MAIN
# ===========================
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--url', help='Comma-separated YouTube Live URLs', required=False)
    args = parser.parse_args()

    raw_urls = args.url or os.getenv('YOUTUBE_LIVE_URLS')
    if not raw_urls:
        print("No URL provided via --url or YOUTUBE_LIVE_URLS env var.")
        return

    target_urls = [u.strip() for u in raw_urls.split(',') if u.strip()]

    # ===========================
    # CONNECTION TO KAFKA
    # ===========================
    from kafka.admin import KafkaAdminClient, NewTopic
    print(f"Waiting for Kafka broker at {KAFKA_BROKER}...")

    kafka_ready = False
    for i in range(30):
        try:
            admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
            admin_client.list_topics()
            admin_client.close()
            print("Kafka is ready!")
            kafka_ready = True
            break
        except Exception as e:
            print(f"Kafka not ready yet ({i+1}/30)...")
            time.sleep(5)
    
    if not kafka_ready:
        print("Kafka did not become ready in time. Exiting.")
        return

    print(f"Connecting to Kafka at {KAFKA_BROKER}...")

    # 1. Ensure Topic Exists (Auto-Create)
    from kafka.admin import KafkaAdminClient, NewTopic
    try:
        admin_client = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
        topic_list = [NewTopic(name=TOPIC_NAME, num_partitions=1, replication_factor=1)]
        existing_topics = admin_client.list_topics()
        if TOPIC_NAME not in existing_topics:
            print(f"Creating topic '{TOPIC_NAME}'...")
            admin_client.create_topics(new_topics=topic_list, validate_only=False)
        admin_client.close()
    except Exception as e:
        print(f"Topic creation warning: {e} (Topic might already exist or Broker not ready)")

    # 2. Connect Producer
    producer = None
    for i in range(10):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            print("Successfully connected to Kafka!")
            break
        except NoBrokersAvailable as e:
            print(f"Connection failed (attempt {i+1}/10): {e}")
            time.sleep(5)

    if not producer:
        print("Could not connect to Kafka after multiple attempts. Exiting.")
        return

    youtube = build('youtube', 'v3', developerKey=API_KEY)

    threads = []
    for url in target_urls:
        video_id = get_video_id(url)
        print(f"Processing URL: {url} -> Video ID: {video_id}")
        live_chat_id = get_live_chat_id(youtube, video_id)
        if live_chat_id:
            t = threading.Thread(target=poll_chat, args=(youtube, video_id, live_chat_id, producer))
            t.daemon = True
            t.start()
            threads.append(t)
        else:
            print(f"Skipping {video_id} (No Live Chat ID found)")

    if not threads:
        print("No active streams to poll. Exiting.")
        return

    print("All monitors started. Press Ctrl+C to stop.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping...")


if __name__ == "__main__":
    main()
