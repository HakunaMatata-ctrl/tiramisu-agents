"""
Configuration for the risk assessment worker.

Every value comes from environment variables, loaded from the project's
``.env`` file when present (variables already set in the process environment
win, which is how Docker Compose passes them). There are no built-in service
credentials: the required variables below must be set or the worker refuses to
start.
"""

import logging
import os
import sys
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load_env_file() -> Optional[str]:
    """Load the ``.env`` next to the project, or in the working directory."""
    for env_path in (os.path.join(PROJECT_DIR, ".env"), os.path.join(os.getcwd(), ".env")):
        if os.path.isfile(env_path):
            load_dotenv(env_path, override=False)
            return env_path
    return None


LOADED_ENV_FILE = load_env_file()


def _str(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _bool(name: str, default: bool) -> bool:
    return _str(name, str(default)).lower() in ("1", "true", "yes", "on")


def _int(name: str, default: int) -> int:
    return int(_str(name) or default)


# Variables without a sensible default. Elasticsearch credentials are optional
# because a cluster may run without security (the local mock stack does).
REQUIRED_VARIABLES = (
    "RABBITMQ_HOST", "RABBITMQ_USER", "RABBITMQ_PASSWORD",
    "PG_HOST", "PG_DBNAME", "PG_USER", "PG_PASSWORD",
    "ELASTICSEARCH_HOST", "ELASTICSEARCH_INDEX",
    "VLLM_BASE_URL", "VLLM_MODEL",
)



# Numeric settings: name -> (default, minimum). Read at call time so the startup
# check sees the real environment.
NUMERIC_SETTINGS = {
    "RABBIT_RETRY_ATTEMPTS": (30, 1),
    "RABBIT_RETRY_DELAY_SECONDS": (2.0, 0.0),
    "VLLM_TIMEOUT": (300, 1),
    "TEMPERATURE": (0.1, 0.0),
    "MAX_OUTPUT_TOKENS": (1024, 1),
    "MAX_INPUT_CHARS": (24000, 1),
}


def _number(name: str):
    default, _minimum = NUMERIC_SETTINGS[name]
    raw = _str(name)
    return type(default)(raw) if raw else default


def configuration_errors() -> List[str]:
    """Unset required variables and out-of-range numeric settings, as messages."""
    errors = [f"{name} is not set" for name in REQUIRED_VARIABLES if not _str(name)]
    for name, (_default, minimum) in NUMERIC_SETTINGS.items():
        try:
            value = _number(name)
        except ValueError:
            errors.append(f"{name} must be a number, got {_str(name)!r}")
            continue
        if value < minimum:
            errors.append(f"{name} must be at least {minimum}, got {value}")
    return errors


# Logging
LOG_LEVEL = _str("LOG_LEVEL", "INFO").upper()
LOG_FILE = _str("LOG_FILE")  # empty: console only

# RabbitMQ (queue name = agent name, as required by the Wiki)
RABBITMQ_QUEUE = _str("RABBITMQ_QUEUE", "risk-assessment-gemma-3-27b")
RABBIT_RETRY_ATTEMPTS = _number("RABBIT_RETRY_ATTEMPTS")
RABBIT_RETRY_DELAY_SECONDS = _number("RABBIT_RETRY_DELAY_SECONDS")

# Elasticsearch: the result index receives the summaries; the source index is
# where the ASR / OCR / text-extraction workers wrote their standard documents.
ELASTICSEARCH_INDEX = _str("ELASTICSEARCH_INDEX")
ELASTICSEARCH_SOURCE_INDEX = _str("ELASTICSEARCH_SOURCE_INDEX") or ELASTICSEARCH_INDEX

# Model API (vLLM, OpenAI-compatible) and generation settings
TEMPERATURE = _number("TEMPERATURE")
MAX_OUTPUT_TOKENS = _number("MAX_OUTPUT_TOKENS")

# Source text longer than this (characters) is summarised in parts, then combined.
MAX_INPUT_CHARS = _number("MAX_INPUT_CHARS")

def get_rabbitmq_config() -> Dict[str, Any]:
    return {
        "host": _str("RABBITMQ_HOST"),
        "port": _int("RABBITMQ_PORT", 5672),
        "username": _str("RABBITMQ_USER"),
        "password": os.environ.get("RABBITMQ_PASSWORD", ""),
        "virtual_host": _str("RABBITMQ_VHOST", "/"),
        "queue": RABBITMQ_QUEUE,
        "retry_attempts": RABBIT_RETRY_ATTEMPTS,
        "retry_delay": RABBIT_RETRY_DELAY_SECONDS,
    }


def get_pg_config() -> Dict[str, Any]:
    return {
        "host": _str("PG_HOST"),
        "port": _int("PG_PORT", 5432),
        "dbname": _str("PG_DBNAME"),
        "user": _str("PG_USER"),
        "password": os.environ.get("PG_PASSWORD", ""),
        "sslmode": _str("PG_SSLMODE", "prefer"),
    }

def get_elasticsearch_config() -> Dict[str, Any]:
    host = _str("ELASTICSEARCH_HOST")
    port = _int("ELASTICSEARCH_PORT", 9200)
    use_ssl = _bool("ELASTICSEARCH_USE_SSL", True)
    scheme = "https" if use_ssl else "http"

    return {
        "endpoint": f"{scheme}://{host}:{port}",
        "username": _str("ELASTICSEARCH_USERNAME"),
        "password": os.environ.get("ELASTICSEARCH_PASSWORD", ""),
        "index": ELASTICSEARCH_INDEX,
        "source_index": ELASTICSEARCH_SOURCE_INDEX,
        "verify_certs": _bool("ELASTICSEARCH_VERIFY_CERTS", True),
        "ca_certs": _str("ELASTICSEARCH_CA_CERTS") or None,
        "create_index": _bool("ELASTICSEARCH_CREATE_INDEX", False),
    }



def get_vllm_config() -> Dict[str, Any]:
    return {
        "base_url": _str("VLLM_BASE_URL"),
        "model": _str("VLLM_MODEL"),
        "timeout": _number("VLLM_TIMEOUT"),
        "temperature": TEMPERATURE,
        "max_tokens": MAX_OUTPUT_TOKENS,
    }


def setup_logging() -> None:
    """Timestamped console logging at LOG_LEVEL, plus an optional log file."""
    level = getattr(logging, LOG_LEVEL, logging.INFO)
    root = logging.getLogger()
    root.setLevel(level)
    root.handlers.clear()
    formatter = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    root.addHandler(console)

    if LOG_FILE:
        try:
            file_handler = logging.FileHandler(LOG_FILE)
            file_handler.setFormatter(formatter)
            root.addHandler(file_handler)
        except OSError as exc:
            root.warning("Could not open log file %s: %s. Logging to console only.", LOG_FILE, exc)

    # Library chatter stays at WARNING so the worker's own stage logs are readable.
    for noisy in ("pika", "urllib3", "elasticsearch", "elastic_transport"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
