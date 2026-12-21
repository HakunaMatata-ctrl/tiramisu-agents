"""
Elasticsearch: read the source results, write the risk assessment.

Documents follow the Wiki standard: the common fields plus ``result``. The
result index is created with the standard strict mapping only when it does not
exist; existing indices are never altered.
"""

import hashlib
import logging
from typing import Any, Dict, List

from elasticsearch import Elasticsearch

logger = logging.getLogger(__name__)

# Mirrors the application's workspace-results-v3 mapping (Wiki step 4 fields),
# so the index can also hold the other workers' standard documents.
RESULT_INDEX_MAPPING: Dict[str, Any] = {
    "mappings": {
        "dynamic": "strict",
        "properties": {
            "workspace_id": {"type": "keyword"},
            "file_id": {"type": "keyword"},
            "file_name": {"type": "text"},
            "file_path": {"type": "keyword"},
            "file_type": {"type": "keyword"},
            "processing_job_id": {"type": "keyword"},
            "agent_id": {"type": "keyword"},
            "task_type": {"type": "keyword"},
            "created_at": {"type": "date"},
            "selected_language": {"type": "keyword"},
            "detected_language": {"type": "keyword"},
            "result": {
                "type": "object",
                "dynamic": "strict",
                "properties": {
                    "band": {"type": "keyword"},
                    "text_ar": {"type": "text"},
                    "text_en": {"type": "text"},
                    "text": {"type": "text"},
                    "page": {"type": "integer"},
                    "confidence_score": {"type": "byte"},
                    "index": {"type": "integer"},
                    "start_time": {"type": "float"},
                    "end_time": {"type": "float"},
                    "speaker": {"type": "keyword"},
                    "entities": {"type": "flattened"},
                    "entities_total": {"type": "integer"},
                    "duration": {"type": "float"},
                },
            },
        },
    }
}


def get_elasticsearch_client(config: Dict[str, Any]) -> Elasticsearch:
    """Create a client and verify the cluster answers; raise RuntimeError otherwise."""
    endpoint = config["endpoint"]
    if endpoint.startswith("http://"):
        logger.warning("Elasticsearch uses plain HTTP; credentials and data are sent without TLS")
    elif not config["verify_certs"]:
        logger.warning("Elasticsearch TLS certificate verification is disabled")
    kwargs: Dict[str, Any] = {
        "verify_certs": config["verify_certs"], "ssl_show_warn": False,
        "request_timeout": 30, "max_retries": 3, "retry_on_timeout": True,
    }
    if config["ca_certs"]:
        kwargs["ca_certs"] = config["ca_certs"]
    if config["username"] and config["password"]:
        kwargs["basic_auth"] = (config["username"], config["password"])
    try:
        client = Elasticsearch(endpoint, **kwargs)
        info = client.info()
    except Exception as exc:
        raise RuntimeError(f"Cannot connect to Elasticsearch at {endpoint}: {exc}") from exc
    logger.info("Connected to Elasticsearch %s: cluster %s (v%s)",
                endpoint, info.get("cluster_name", "?"), info.get("version", {}).get("number", "?"))
    return client


def ensure_result_index(client: Elasticsearch, index: str, create: bool) -> None:
    """Make sure the result index exists; create it with the standard mapping when allowed."""
    if client.indices.exists(index=index):
        logger.info("Elasticsearch index %r exists", index)
        return
    if not create:
        raise RuntimeError(f"Elasticsearch index {index!r} does not exist and ELASTICSEARCH_CREATE_INDEX is false")
    client.indices.create(index=index, **RESULT_INDEX_MAPPING)
    logger.info("Created Elasticsearch index %r with the standard result mapping", index)


def _number(value: Any) -> float:
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) else 0


def _normalize_source_document(hit: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize current and legacy source documents."""
    doc = dict(hit["_source"], _id=hit["_id"])

    result = doc.get("result")
    result = dict(result) if isinstance(result, dict) else {}

    # Legacy text and segment metadata.
    for current, legacy in (
        ("text", "chunk_text"),
        ("index", "chunk_index"),
        ("speaker", "speaker"),
        ("start_time", "start_time"),
        ("end_time", "end_time"),
        ("page", "page"),
    ):
        if result.get(current) is None and doc.get(legacy) is not None:
            result[current] = doc[legacy]

    # Support legacy OCR, document and caption results.
    if result.get("text") is None:
        for field in ("text", "caption", "translated_text"):
            value = doc.get(field)
            if isinstance(value, str) and value.strip():
                result["text"] = value
                break

    # Support legacy ASR timestamps.
    if result.get("start_time") is None:
        result["start_time"] = doc.get("start")

    if result.get("end_time") is None:
        result["end_time"] = doc.get("end")

    doc["result"] = result
    return doc

def _reading_order(doc: Dict[str, Any]):
    """Page, then segment index, then start time, then write time: document and transcript order."""
    result = doc.get("result") or {}
    return (_number(result.get("page")), _number(result.get("index")), _number(result.get("start_time")),
            str(doc.get("created_at") or ""), doc["_id"])


def fetch_source_documents(client: Elasticsearch, index: str, workspace_id: str, file_id: str,
                           source_job_id: str, page_size: int = 500) -> List[Dict[str, Any]]:
    """
    Return the standard documents written by the source job for this exact file
    and workspace, in reading order. Filtering on all three ids guarantees that
    content of another file can never be summarised.
    """
    
    query = {
        "bool": {
            "filter": [
                {"term": {"workspace_id": workspace_id}},
                {"term": {"file_id": file_id}},
            ],
            "should": [
                {"term": {"processing_job_id": source_job_id}},
                {"term": {"process_id": source_job_id}},
            ],
            "minimum_should_match": 1,
        }
    }

    documents: List[Dict[str, Any]] = []
    response = client.search(index=index, query=query, size=page_size, scroll="2m")
    scroll_id = response.get("_scroll_id")
    try:
        while True:
            hits = response["hits"]["hits"]
            if not hits:
                break
            for hit in hits:
                documents.append(_normalize_source_document(hit))
            if not scroll_id:
                break
            response = client.scroll(scroll_id=scroll_id, scroll="2m")
            scroll_id = response.get("_scroll_id") or scroll_id  # Elasticsearch may hand out a new id per page
    finally:
        if scroll_id:
            try:
                client.clear_scroll(scroll_id=scroll_id)
            except Exception:
                pass
    documents.sort(key=_reading_order)
    logger.info("Fetched %d source document(s) for job %s (file %s) from %r", len(documents), source_job_id, file_id, index)
    return documents


def result_document_id(processing_job_id: str) -> str:
    """One deterministic id per job, so a redelivered job overwrites instead of duplicating."""
    return hashlib.sha256(f"{processing_job_id}:risk-assessment:0".encode("utf-8")).hexdigest()


def index_result_document(
    client: Elasticsearch,
    index: str,
    doc_id: str,
    document: Dict[str, Any]
) -> None:
    """Write a validated risk assessment result."""

    result = document.get("result")

    if not isinstance(result, dict):
        raise ValueError("Missing risk assessment result")

    if set(result) != {"band", "text_ar", "text_en"}:
        raise ValueError(
            "Risk assessment result must contain exactly "
            "band, text_ar and text_en"
        )

    response = client.index(
        index=index,
        id=doc_id,
        document=document
    )

    outcome = response.get("result")

    if outcome not in ("created", "updated"):
        raise RuntimeError(
            f"Unexpected Elasticsearch result {outcome!r} "
            f"for document {doc_id}"
        )

    logger.info(
        "Indexed risk assessment document %s into %r (%s)",
        doc_id, index, outcome
    )
