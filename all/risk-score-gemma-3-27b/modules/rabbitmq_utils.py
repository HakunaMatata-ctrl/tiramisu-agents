"""
RabbitMQ consumption (Wiki step 2).

One message at a time (prefetch 1), manual acknowledgement. The message
handler returns one of the outcomes below and this module performs the
matching broker operation, so acknowledgement logic lives in one place.

A summary can take many minutes of model time. pika's BlockingConnection only
sends heartbeats while it is given control, so the handler runs in a helper
thread and this thread keeps servicing the connection meanwhile. Without that
the broker would close the connection during a long job and redeliver it.
"""

import json
import logging
import threading
import time
from typing import Any, Callable, Dict, Optional, Tuple

import pika
import pika.exceptions

logger = logging.getLogger(__name__)

ACK = "ack"          # job finished (COMPLETED written): remove the message
REJECT = "reject"    # message or job is wrong (FAILED written or no job row): drop it
REQUEUE = "requeue"  # PostgreSQL unavailable: give the message back after a pause


def connect_with_retry(config: Dict[str, Any]) -> Tuple[pika.BlockingConnection, Any]:
    """Connect, declare the durable queue and set prefetch 1, retrying on failure."""
    attempts = max(1, int(config["retry_attempts"]))
    parameters = pika.ConnectionParameters(
        host=config["host"], port=config["port"], virtual_host=config["virtual_host"],
        credentials=pika.PlainCredentials(config["username"], config["password"]),
        heartbeat=60, blocked_connection_timeout=300, socket_timeout=10.0,
    )
    last_error: Optional[Exception] = None
    for attempt in range(1, attempts + 1):
        try:
            logger.info("Connecting to RabbitMQ at %s:%s (attempt %d/%d)", config["host"], config["port"], attempt, attempts)
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
            channel.queue_declare(queue=config["queue"], durable=True)
            channel.basic_qos(prefetch_count=1)
            logger.info("Connected to RabbitMQ; consuming queue %r", config["queue"])
            return connection, channel
        except (pika.exceptions.AMQPError, OSError) as exc:
            last_error = exc
            logger.warning("RabbitMQ connection failed: %s", exc)
            if attempt < attempts:
                time.sleep(config["retry_delay"])
    raise RuntimeError(f"Cannot connect to RabbitMQ after {attempts} attempts: {last_error}")


def run_with_heartbeats(connection, handler: Callable[[bytes], str], body: bytes) -> str:
    """Run the handler in a thread while this thread keeps the connection alive."""
    result: Dict[str, Any] = {}

    def target():
        try:
            result["outcome"] = handler(body)
        except Exception as exc:  # a bug in the handler must not kill the consumer
            logger.error("Message handler crashed: %s", exc, exc_info=True)
            result["outcome"] = REJECT

    worker = threading.Thread(target=target, name="summary-job", daemon=True)
    worker.start()
    try:
        while worker.is_alive():
            connection.process_data_events(time_limit=1.0)  # sends/receives heartbeats
    finally:
        # If the broker dropped the connection, the unacked message will be
        # redelivered. Wait for the running job first so the redelivery never
        # overlaps with it; by then the job row is COMPLETED or FAILED.
        worker.join()
    return result["outcome"]


def consume_messages(config: Dict[str, Any], handler: Callable[[bytes], str], stop_event: threading.Event) -> None:
    """Consume until stop_event is set; reconnect after AMQP errors."""
    while not stop_event.is_set():
        connection, channel = connect_with_retry(config)
        try:
            logger.info("Waiting for summary messages on %r. Press CTRL+C to stop.", config["queue"])
            for method, _properties, body in channel.consume(queue=config["queue"], auto_ack=False, inactivity_timeout=1.0):
                if stop_event.is_set():
                    break
                if method is None:  # inactivity tick: lets the stop flag be checked
                    continue
                outcome = run_with_heartbeats(connection, handler, body)
                if outcome == ACK:
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                elif outcome == REQUEUE:
                    # Pause before handing the message back so an outage does
                    # not turn into a tight redelivery loop.
                    connection.sleep(config["retry_delay"])
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                else:
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        except pika.exceptions.AMQPError as exc:
            if stop_event.is_set():
                break
            logger.error("AMQP error while consuming: %s. Unacknowledged messages will be redelivered; reconnecting in %.1fs",
                         exc, config["retry_delay"])
            time.sleep(config["retry_delay"])
        finally:
            for closer in (channel.cancel, connection.close):
                try:
                    closer()
                except Exception:
                    pass
    logger.info("RabbitMQ consumer stopped")


def parse_message(body: bytes) -> Optional[Dict[str, Any]]:
    """Decode a JSON object body; None (and an error log) when it is not one."""
    try:
        message = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        logger.error("Message body is not valid JSON: %s", exc)
        return None
    if not isinstance(message, dict):
        logger.error("Message is not a JSON object")
        return None
    return message
