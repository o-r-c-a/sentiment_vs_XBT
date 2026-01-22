import time
import logging
import os
import requests
from datetime import datetime
from influxdb import InfluxDBClient
from requests.exceptions import RequestException
from dotenv import load_dotenv

# --- CONFIGURATION ---
load_dotenv()

# CoinGecko IDs we want to track
TARGET_COINS = ['bitcoin', 'ethereum', 'solana', 'cardano', 'ripple']

# InfluxDB Settings
INFLUX_HOST = os.getenv('INFLUX_HOST', 'localhost')
INFLUX_PORT = int(os.getenv('INFLUX_PORT', 8086))
INFLUX_USER = os.getenv('INFLUX_USER', 'admin')
INFLUX_PASS = os.getenv('INFLUX_PASSWORD')
DB_NAME = os.getenv('INFLUX_DB', 'crypto_db')

POLL_INTERVAL = int(os.getenv('CG_POLL_INTERVAL', 60))

# CoinGecko API Key
CG_API_KEY = os.getenv('COINGECKO_API')
CG_URL = "https://api.coingecko.com/api/v3/simple/price"

# Validate presence of necessary settings
if not INFLUX_PASS:
    raise ValueError("INFLUX_PASSWORD is missing from environment variables.")
if not CG_API_KEY:
    logging.warning("COINGECKO_API is missing. API calls may be rate-limited.")

# SETUP
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger()

# Initialize Database Client
db_client = InfluxDBClient(
    host=INFLUX_HOST,
    port=INFLUX_PORT,
    username=INFLUX_USER,
    password=INFLUX_PASS
)

def setup_database():
    """Create the database if it doesn't exist, with retry logic."""
    max_retries = 30
    retry_delay = 2

    for attempt in range(max_retries):
        try:
            databases = db_client.get_list_database()
            if not any(db['name'] == DB_NAME for db in databases):
                logger.info(f"Database '{DB_NAME}' not found. Creating it...")
                db_client.create_database(DB_NAME)

            db_client.switch_database(DB_NAME)
            logger.info(f"Connected to InfluxDB: {DB_NAME}")
            return  # Success!
        except Exception as e:
            logger.warning(
                f"InfluxDB not ready yet (Attempt {attempt + 1}/{max_retries}). Retrying in {retry_delay}s... Error: {e}")
            time.sleep(retry_delay)

    logger.error("Failed to connect to InfluxDB after multiple retries. Exiting.")
    exit(1)


def fetch_and_store():
    """Fetch prices from CoinGecko using Requests and write to InfluxDB."""
    try:
        # Prepare parameters for the Manual Request
        params = {
            'ids': ','.join(TARGET_COINS),
            'vs_currencies': 'usd',
            'include_24hr_change': 'true',
            'include_last_updated_at': 'true'
        }

        # Use the correct header for Demo Keys
        headers = {}
        if CG_API_KEY:
            headers['x-cg-demo-api-key'] = CG_API_KEY

        # Make the request
        response = requests.get(CG_URL, params=params, headers=headers, timeout=10)

        # Check for HTTP errors (403 Forbidden, 429 Rate Limit, etc.)
        response.raise_for_status()
        data = response.json()

        points = []
        current_time = datetime.utcnow().isoformat()

        for coin_id, stats in data.items():
            price = stats.get('usd')
            change_24h = stats.get('usd_24h_change')

            if price is None:
                continue

            # InfluxDB Point Structure
            point = {
                "measurement": "crypto_price",
                "tags": {
                    "coin": coin_id,
                    "source": "coingecko"
                },
                "time": current_time,
                "fields": {
                    "price_usd": float(price),
                    "change_24h": float(change_24h) if change_24h else 0.0
                }
            }
            points.append(point)
            logger.info(f"Fetched {coin_id}: ${price} ({change_24h}%)")

        if points:
            db_client.write_points(points)
            logger.info(f"Successfully wrote {len(points)} records to InfluxDB.")

    except RequestException as e:
        logger.warning(f"Network error contacting CoinGecko: {e}")
        # Print response text if available to debug API errors
        if hasattr(e, 'response') and e.response is not None:
            logger.warning(f"API Response: {e.response.text}")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")


if __name__ == "__main__":
    setup_database()

    logger.info("Starting CoinGecko Poller (Requests Version)...")
    while True:
        fetch_and_store()
        logger.info(f"Sleeping for {POLL_INTERVAL} seconds...")
        time.sleep(POLL_INTERVAL)