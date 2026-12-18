"""
RabbitMQ consumption and publishing.

Consumes document processing messages with manual acknowledgement
and publishes extracted image jobs to default OCR and captioning agents.

Processes one document at a time while maintaining RabbitMQ heartbeats.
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


def connect_with_retry(
    config: Dict[str, Any],
    stop_event: threading.Event,
) -> Optional[Tuple[pika.BlockingConnection, Any]]:
    """Keep reconnecting until connected or shutdown is requested."""

    parameters = pika.ConnectionParameters(
        host=config["host"],
        port=config["port"],
        virtual_host=config["virtual_host"],
        credentials=pika.PlainCredentials(
            config["username"],
            config["password"],
        ),
        heartbeat=60,
        blocked_connection_timeout=300,
        socket_timeout=10.0,
    )

    attempt = 0
    initial_delay = max(1.0, float(config["retry_delay"]))
    delay = min(initial_delay, 30.0)

    while not stop_event.is_set():
        attempt += 1
        connection = None
        connected = False

        try:
            logger.info(
                "Connecting to RabbitMQ at %s:%s (attempt %d)",
                config["host"],
                config["port"],
                attempt,
            )

            connection = pika.BlockingConnection(parameters)

            channel = connection.channel()
            channel.queue_declare(
                queue=config["queue"],
                durable=True,
            )
            channel.basic_qos(prefetch_count=1)

            logger.info(
                "Connected to RabbitMQ; consuming queue %r",
                config["queue"],
            )

            connected = True
            return connection, channel

        except (
            pika.exceptions.ProbableAuthenticationError,
            pika.exceptions.ProbableAccessDeniedError,
            pika.exceptions.ChannelClosedByBroker,
        ):
            raise

        except (pika.exceptions.AMQPError, OSError) as exc:
            logger.warning(
                "RabbitMQ connection failed: %r. "
                "Retrying in %.1f seconds",
                exc,
                delay,
            )

        finally:
            if connection is not None and not connected:
                try:
                    if connection.is_open:
                        connection.close()
                except Exception:
                    pass

        if stop_event.wait(delay):
            break

        delay = min(delay * 2, 30.0)

    return None

def run_with_heartbeats(connection, handler: Callable[[bytes], str], body: bytes) -> str:
    """Run the handler in a thread while this thread keeps the connection alive."""
    result: Dict[str, Any] = {}

    def target():
        try:
            result["outcome"] = handler(body)
        except Exception as exc:  # a bug in the handler must not kill the consumer
            logger.error("Message handler crashed: %s", exc, exc_info=True)
            result["outcome"] = REJECT

    worker = threading.Thread(target=target, name="document-job", daemon=True)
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
        connected = connect_with_retry(config, stop_event)

        if connected is None:
            break

        connection, channel = connected
        try:
            logger.info("Waiting for document messages on %r. Press CTRL+C to stop.", config["queue"])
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
        except (
            pika.exceptions.ProbableAuthenticationError,
            pika.exceptions.ProbableAccessDeniedError,
            pika.exceptions.ChannelClosedByBroker,
        ):
            raise
        except (pika.exceptions.AMQPError, OSError) as exc:
            if stop_event.is_set():
                break
            logger.error("AMQP error while consuming: %s. Unacknowledged messages will be redelivered; reconnecting in %.1fs",
                         exc, config["retry_delay"])
            stop_event.wait(config["retry_delay"])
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

# ---------------------------------------------------------------------------
# Publish extracted image jobs
# ---------------------------------------------------------------------------

def publish_image_jobs(config: Dict[str, Any], image: Dict[str, Any]) -> None:
    """Publish registered image jobs to their assigned agent queues."""

    if not image["jobs"]:
        logger.warning(
            "No default image agents configured for image %s",
            image["file_id"],
        )
        return

    parameters = pika.ConnectionParameters(
        host=config["host"],
        port=config["port"],
        virtual_host=config["virtual_host"],
        credentials=pika.PlainCredentials(
            config["username"],
            config["password"],
        ),
        heartbeat=60,
        blocked_connection_timeout=300,
        socket_timeout=10.0,
    )

    connection = pika.BlockingConnection(parameters)

    try:
        channel = connection.channel()
        channel.confirm_delivery()

        for job in image["jobs"]:

            task_type = job["task_code"]

            message = {
                "workspace_id": image["workspace_id"],
                "file_id": image["file_id"],
                "file_name": image["file_name"],
                "file_path": image["file_path"],
                "file_type": image["file_type"].lower(),
                "mime_type": image["mime_type"],
                "processing_job_id": job["processing_job_id"],
                "agent_id": job["agent_id"],
                "task_type": task_type,
                "selected_language": None,
                "source_processing_job_id": None,
            }

            channel.basic_publish(
                exchange="",
                routing_key=job["queue_name"],
                body=json.dumps(message),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    content_type="application/json",
                    message_id=job["processing_job_id"],
                ),
                mandatory=True,
            )

            logger.info(
                "Published image job %s to queue %s",
                job["processing_job_id"],
                job["queue_name"],
            )

    finally:
        if connection.is_open:
            connection.close()