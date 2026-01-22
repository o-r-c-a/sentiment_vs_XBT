import os
import time
import logging
import json
import feedparser
from kafka import KafkaProducer
from datetime import datetime
import hashlib

# configuration
KAFKA_TOPIC = "reddit-stream"
KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
SUBREDDITS = ["CryptoCurrency", "CryptoMarkets", "Bitcoin", "Ethereum", "Monero",
             "ethtrader", "binance", "defi", "Solana", "Cardano", "CryptoTrading", "ethfinance"]
POLL_INTERVAL = 60  # Reddit policy: API requests no more frequent than every 30s (might be different for RSS)

# SETUP
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger()

def create_kafka_producer():
    """Attempts to create a Kafka Producer with retries."""
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVER,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            logger.info("Successfully connected to Kafka!")
            return producer
        except Exception as e:
            logger.warning(f"Kafka not ready yet. Retrying in 5s... Error: {e}")
            time.sleep(5)
# Initialize Producer with retry logic
producer = create_kafka_producer()

# Keep track of posts we've already seen to avoid duplicates
seen_posts = set()

def get_rss_data(subreddit):
    url = f"https://www.reddit.com/r/{subreddit}/new/.rss"
    # User-agent is polite/required to avoid being blocked
    feed = feedparser.parse(url, agent="Mozilla/5.0 (compatible; CryptoBot/1.0)")
    return feed.entries

logger.info(f"Starting RSS Stream for: {SUBREDDITS}")
while True:
    for sub in SUBREDDITS:
        try:
            entries = get_rss_data(sub)
            logger.info(f"Checking r/{sub}... found {len(entries)} entries.")

            for entry in entries:
                # creating a unique id for the post based on its link
                post_id = entry.link

                if post_id not in seen_posts:
                    payload = {
                        "source": "reddit_rss",
                        "subreddit": sub,
                        "title": entry.title,
                        # RSS summary often contains HTML, we take the raw text if possible
                        # or just stick to the title for sentiment
                        "summary": entry.summary if 'summary' in entry else "",
                        "link": entry.link,
                        "published": entry.published,
                        "timestamp": datetime.now().isoformat()
                    }
                    # send to Kafka
                    producer.send(KAFKA_TOPIC, payload)

                    # Add to seen set
                    seen_posts.add(post_id)
                    logger.info(f"   -> Sent: {entry.title[:30]}...")

        except Exception as e:
            logger.error(f"Error fetching {sub}: {e}")

    producer.flush()  # ensure all messages are actually sent to Kafka
    logger.info(f"Sleeping for {POLL_INTERVAL} seconds...")
    time.sleep(POLL_INTERVAL)