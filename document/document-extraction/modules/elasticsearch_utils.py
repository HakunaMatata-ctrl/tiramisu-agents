
"""
Elasticsearch connection and document extraction results.

Writes document text results to the existing Elasticsearch index.
Uses deterministic document IDs to prevent duplicate results.
"""

import hashlib
import logging
from typing import Any, Dict

from elasticsearch import Elasticsearch

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Elasticsearch connection
# ---------------------------------------------------------------------------

def get_elasticsearch_client(config: Dict[str, Any]) -> Elasticsearch:
    """Create and verify the Elasticsearch connection."""

    endpoint = config["endpoint"]

    if endpoint.startswith("http://"):
        logger.warning("Elasticsearch uses plain HTTP without TLS")
    elif not config["verify_certs"]:
        logger.warning("Elasticsearch TLS verification is disabled")

    kwargs = {
        "request_timeout": 30,
        "max_retries": 3,
        "retry_on_timeout": True,
    }

    if endpoint.startswith("https://"):
        kwargs["verify_certs"] = config["verify_certs"]

        if config["ca_certs"]:
            kwargs["ca_certs"] = config["ca_certs"]

    if config["username"] and config["password"]:
        kwargs["basic_auth"] = (
            config["username"],
            config["password"],
        )

    client = Elasticsearch(endpoint, **kwargs)

    try:
        info = client.info()
    except Exception:
        client.close()
        raise

    logger.info(
        "Connected to Elasticsearch %s: cluster %s",
        endpoint,
        info.get("cluster_name", "?"),
    )

    return client


# ---------------------------------------------------------------------------
# Index verification
# ---------------------------------------------------------------------------

def ensure_result_index(client: Elasticsearch, index: str) -> None:
    """Verify that the result index already exists."""

    if not client.indices.exists(index=index):
        raise RuntimeError(
            f"Elasticsearch index {index!r} does not exist"
        )

    logger.info("Elasticsearch index %r exists", index)


# ---------------------------------------------------------------------------
# Document result ID
# ---------------------------------------------------------------------------

def result_document_id(processing_job_id: str, page: int) -> str:
    """Generate a deterministic result ID for each document page."""

    value = f"{processing_job_id}:document-extraction:{page}"

    return hashlib.sha256(
        value.encode("utf-8")
    ).hexdigest()


# ---------------------------------------------------------------------------
# Index document extraction results
# ---------------------------------------------------------------------------

def index_result_document(
    client: Elasticsearch,
    index: str,
    doc_id: str,
    document: Dict[str, Any],
) -> None:
    """Write a document extraction result."""

    response = client.index(
        index=index,
        id=doc_id,
        document=document,
    )

    outcome = response.get("result")

    if outcome not in ("created", "updated"):
        raise RuntimeError(
            f"Unexpected Elasticsearch result: {outcome!r}"
        )

    logger.info(
        "Indexed document result %s into %r (%s)",
        doc_id,
        index,
        outcome,
    )
