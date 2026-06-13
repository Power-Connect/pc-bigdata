"""
MQTT-to-Kafka bridge for PowerConnect big data pipeline.

Subscribes to MQTT topic smartmeter/+/data and forwards each message
to the Kafka topic meter.readings.raw wrapped in a standard envelope.
"""

import json
import logging
import os
import signal
import sys
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from confluent_kafka import Producer, KafkaException

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger("mqtt-kafka-bridge")

# ---------------------------------------------------------------------------
# Configuration (environment variables with sane defaults)
# ---------------------------------------------------------------------------
MQTT_BROKER_URL = os.environ.get("MQTT_BROKER_URL", "localhost")
MQTT_BROKER_PORT = int(os.environ.get("MQTT_BROKER_PORT", "1883"))
MQTT_TOPIC = "smartmeter/+/data"
MQTT_CLIENT_ID = os.environ.get("MQTT_CLIENT_ID", "pc-mqtt-kafka-bridge")
MQTT_KEEPALIVE = int(os.environ.get("MQTT_KEEPALIVE", "60"))

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = "meter.readings.raw"

# ---------------------------------------------------------------------------
# Kafka producer (module-level so callbacks can access it)
# ---------------------------------------------------------------------------
kafka_producer = Producer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": 1,
        "linger.ms": 5,
    }
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def extract_meter_id(topic: str) -> str:
    """Extract the meterId wildcard segment from 'smartmeter/<meterId>/data'."""
    parts = topic.split("/")
    if len(parts) >= 3:
        return parts[1]
    return topic  # fallback: use entire topic string


def build_envelope(mqtt_topic: str, raw_payload: bytes) -> dict:
    """Wrap a raw MQTT payload in the standard PowerConnect envelope."""
    meter_id = extract_meter_id(mqtt_topic)

    try:
        payload = json.loads(raw_payload.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        payload = raw_payload.decode("utf-8", errors="replace")

    return {
        "meterId": meter_id,
        "topic": mqtt_topic,
        "payload": payload,
        "ingestedAt": datetime.now(timezone.utc).isoformat(),
        "source": "mqtt-bridge",
    }


def delivery_report(err, msg):
    """Confluent-Kafka delivery callback."""
    if err is not None:
        log.error("Kafka delivery failed for key=%s: %s", msg.key(), err)
    else:
        log.debug(
            "Kafka delivery OK: topic=%s partition=%d offset=%d key=%s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            msg.key().decode("utf-8") if msg.key() else None,
        )


# ---------------------------------------------------------------------------
# MQTT callbacks
# ---------------------------------------------------------------------------

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        log.info("Connected to MQTT broker %s:%d", MQTT_BROKER_URL, MQTT_BROKER_PORT)
        client.subscribe(MQTT_TOPIC, qos=1)
        log.info("Subscribed to MQTT topic: %s", MQTT_TOPIC)
    else:
        log.error("MQTT connection refused, return code %d", rc)


def on_disconnect(client, userdata, rc):
    if rc != 0:
        log.warning("Unexpected MQTT disconnect (rc=%d); will reconnect automatically.", rc)
    else:
        log.info("MQTT disconnected cleanly.")


def on_message(client, userdata, msg):
    log.info("MQTT message received: topic=%s len=%d", msg.topic, len(msg.payload))

    try:
        envelope = build_envelope(msg.topic, msg.payload)
        meter_id = envelope["meterId"]
        value = json.dumps(envelope).encode("utf-8")

        kafka_producer.produce(
            KAFKA_TOPIC,
            key=meter_id.encode("utf-8"),
            value=value,
            callback=delivery_report,
        )
        # Poll to trigger delivery callbacks without blocking
        kafka_producer.poll(0)

        log.info("Queued to Kafka: topic=%s key=%s", KAFKA_TOPIC, meter_id)

    except KafkaException as exc:
        log.error("Kafka produce error: %s", exc)
    except Exception as exc:  # pylint: disable=broad-except
        log.error("Unexpected error processing message: %s", exc, exc_info=True)


# ---------------------------------------------------------------------------
# Signal handling for clean shutdown
# ---------------------------------------------------------------------------
_shutdown = False


def _handle_signal(signum, frame):  # noqa: ARG001
    global _shutdown  # pylint: disable=global-statement
    log.info("Received signal %d, initiating shutdown…", signum)
    _shutdown = True


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    client = mqtt.Client(client_id=MQTT_CLIENT_ID, clean_session=True)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    # Enable automatic reconnect with exponential back-off (1 s … 120 s)
    client.reconnect_delay_set(min_delay=1, max_delay=120)

    log.info(
        "Connecting to MQTT broker %s:%d as client-id=%s",
        MQTT_BROKER_URL,
        MQTT_BROKER_PORT,
        MQTT_CLIENT_ID,
    )
    client.connect(MQTT_BROKER_URL, MQTT_BROKER_PORT, keepalive=MQTT_KEEPALIVE)

    # Non-blocking network loop; we drive it manually so we can check _shutdown
    client.loop_start()

    log.info(
        "Bridge running — MQTT topic '%s' -> Kafka topic '%s' (bootstrap=%s)",
        MQTT_TOPIC,
        KAFKA_TOPIC,
        KAFKA_BOOTSTRAP_SERVERS,
    )

    try:
        while not _shutdown:
            # Flush any lingering Kafka messages periodically
            kafka_producer.poll(1.0)
    finally:
        log.info("Flushing remaining Kafka messages…")
        remaining = kafka_producer.flush(timeout=10)
        if remaining > 0:
            log.warning("%d Kafka message(s) were not delivered before shutdown.", remaining)

        log.info("Stopping MQTT loop…")
        client.loop_stop()
        client.disconnect()
        log.info("Bridge stopped.")
        sys.exit(0)


if __name__ == "__main__":
    main()
