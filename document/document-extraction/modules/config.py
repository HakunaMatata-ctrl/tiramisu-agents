
import logging
import os

from dotenv import load_dotenv

logger = logging.getLogger(__name__)


def load_env_file() -> bool:
    """Load .env file with fallback paths for Docker and local runs."""
    possible_paths = [
        os.getenv("ENV_FILE"),
        os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env"),
        "/app/.env",
        os.path.join(os.getcwd(), ".env"),
    ]

    for env_path in possible_paths:
        if env_path and os.path.isfile(env_path):
            load_dotenv(env_path, override=False)
            print(f"Loaded .env from: {env_path}")
            return True

    print("No .env file found; using process environment")
    return False


load_env_file()


# ---------------------------------------------------------------------------
# Elasticsearch
# ---------------------------------------------------------------------------
ELASTICSEARCH_HOST = os.getenv("ELASTICSEARCH_HOST", "localhost")
ELASTICSEARCH_PORT = int(os.getenv("ELASTICSEARCH_PORT", "9200"))
ELASTICSEARCH_USERNAME = os.getenv("ELASTICSEARCH_USERNAME", "elastic")
ELASTICSEARCH_PASSWORD = os.getenv("ELASTICSEARCH_PASSWORD", "")
ELASTICSEARCH_INDEX = os.getenv("ELASTICSEARCH_INDEX", "sent-v1")
ELASTICSEARCH_USE_SSL = os.getenv("ELASTICSEARCH_USE_SSL", "false").lower() in {"1", "true", "yes", "on"}
ELASTICSEARCH_VERIFY_CERTS = os.getenv("ELASTICSEARCH_VERIFY_CERTS", "true").lower() in {"1", "true", "yes", "on"}
ELASTICSEARCH_CA_CERTS = os.getenv("ELASTICSEARCH_CA_CERTS", "")

ELASTICSEARCH_ENDPOINT = (
    f"{'https' if ELASTICSEARCH_USE_SSL else 'http'}"
    f"://{ELASTICSEARCH_HOST}:{ELASTICSEARCH_PORT}"
)

ELASTICSEARCH_CREATE_INDEX = os.getenv(
    "ELASTICSEARCH_CREATE_INDEX", "false"
).lower() in {"1", "true", "yes", "on"}

ELASTICSEARCH_CONFIG = {
    "endpoint": ELASTICSEARCH_ENDPOINT,
    "username": ELASTICSEARCH_USERNAME,
    "password": ELASTICSEARCH_PASSWORD,
    "index": ELASTICSEARCH_INDEX,
    "verify_certs": ELASTICSEARCH_VERIFY_CERTS,
    "ca_certs": ELASTICSEARCH_CA_CERTS,
    "create_index": ELASTICSEARCH_CREATE_INDEX,
}

# ---------------------------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------------------------
PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_SSLMODE = os.getenv("PG_SSLMODE", "prefer")
PG_DBNAME = os.getenv("PG_DBNAME", "")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD", "")

PG_CONFIG = {
    "host": PG_HOST,
    "port": PG_PORT,
    "sslmode": PG_SSLMODE,
    "dbname": PG_DBNAME,
    "user": PG_USER,
    "password": PG_PASSWORD,
}

# ---------------------------------------------------------------------------
# S3 / MinIO
# ---------------------------------------------------------------------------
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "localhost:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "")
S3_BUCKET = os.getenv("S3_BUCKET", "")
S3_SECURE = os.getenv("S3_SECURE", "false").lower() in {"1", "true", "yes", "on"}

# ---------------------------------------------------------------------------
# RabbitMQ
# ---------------------------------------------------------------------------
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")
RABBITMQ_VHOST = os.getenv("RABBITMQ_VHOST", "/")
RABBITMQ_QUEUE = os.getenv("RABBITMQ_QUEUE", "document-extraction")

RABBIT_RETRY_ATTEMPTS = int(os.getenv("RABBIT_RETRY_ATTEMPTS", "30"))
RABBIT_RETRY_DELAY_SECONDS = float(os.getenv("RABBIT_RETRY_DELAY_SECONDS", "2.0"))

# Temporary until image routing is updated
# QWEN_QUEUE = os.getenv("QWEN_QUEUE", "ocr-qwen-2.5-7b")

RABBITMQ_CONFIG = {
    "host": RABBITMQ_HOST,
    "port": RABBITMQ_PORT,
    "username": RABBITMQ_USER,
    "password": RABBITMQ_PASSWORD,
    "virtual_host": RABBITMQ_VHOST,
    "queue": RABBITMQ_QUEUE,
    "retry_attempts": RABBIT_RETRY_ATTEMPTS,
    "retry_delay": RABBIT_RETRY_DELAY_SECONDS,
}

# ---------------------------------------------------------------------------
# Worker
# ---------------------------------------------------------------------------
TEMP_DIRECTORY = os.getenv("TEMP_DIRECTORY", "/tmp/document_worker")
STARTUP_DEPENDENCY_CHECK = os.getenv("STARTUP_DEPENDENCY_CHECK", "true").lower() in {"1", "true", "yes", "on"}

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
LOG_FILE = os.getenv("LOG_FILE", "")
