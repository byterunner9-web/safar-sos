"""Kafka runtime for the safar-sos Condense custom transform."""
from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

from sos import SOSEngine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s :: %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("safar-sos")


def env(*names: str, default: str = "") -> str:
    for name in names:
        value = os.getenv(name)
        if value:
            return value.strip()
    return default


def kafka_config() -> dict:
    cfg: dict = {
        "bootstrap_servers": [
            s.strip()
            for s in env(
                "KAFKA_BOOTSTRAP_SERVERS", "BOOTSTRAP_SERVERS", "KAFKA_BROKERS"
            ).split(",")
            if s.strip()
        ],
        "security_protocol": env("KAFKA_SECURITY_PROTOCOL", default="SASL_SSL"),
    }
    username = env("KAFKA_SASL_USERNAME", "SASL_USERNAME")
    password = env("KAFKA_SASL_PASSWORD", "SASL_PASSWORD")
    if username:
        cfg.update(
            {
                "sasl_mechanism": env("KAFKA_SASL_MECHANISM", default="SCRAM-SHA-512"),
                "sasl_plain_username": username,
                "sasl_plain_password": password,
            }
        )
    return cfg


def main() -> None:
    cfg = kafka_config()
    input_topic = env("INPUT_TOPIC", "INPUT_TOPICS", "SOURCE_TOPIC")
    output_topic = env("OUTPUT_TOPIC", "OUTPUT_TOPICS", "SINK_TOPIC")

    if not cfg["bootstrap_servers"] or not input_topic or not output_topic:
        log.error(
            "Missing configuration. Set KAFKA_BOOTSTRAP_SERVERS, INPUT_TOPIC and "
            "OUTPUT_TOPIC in the transform ENVs."
        )
        sys.exit(2)

    group = env("CONSUMER_GROUP", default=f"safar-sos-{input_topic}")
    log.info("starting: %s -> %s (group=%s)", input_topic, output_topic, group)

    engine = SOSEngine()
    running = {"ok": True}
    stats = {"in": 0, "sos_out": 0}

    def _stop(*_args):
        running["ok"] = False

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    consumer = None
    producer = None

    while running["ok"]:
        try:
            if consumer is None:
                consumer = KafkaConsumer(
                    input_topic,
                    group_id=group,
                    auto_offset_reset="latest",
                    enable_auto_commit=True,
                    consumer_timeout_ms=1000,
                    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                    **cfg,
                )
            if producer is None:
                producer = KafkaProducer(
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    linger_ms=10,
                    acks="all",
                    retries=5,
                    **cfg,
                )

            for message in consumer:
                if not running["ok"]:
                    break
                stats["in"] += 1
                try:
                    alerts = engine.process(message.value)
                    for alert in alerts:
                        producer.send(output_topic, alert)
                        stats["sos_out"] += 1
                    if alerts:
                        producer.flush(timeout=5)
                except Exception:
                    log.exception("failed to process SOS event: %s", str(message.value)[:400])

        except KafkaError:
            log.exception("broker error, reconnecting in 5s")
            consumer, producer = None, None
            time.sleep(5)
        except Exception:
            log.exception("unexpected error, reconnecting in 5s")
            consumer, producer = None, None
            time.sleep(5)

    log.info("stopped. %s", stats)
    if consumer is not None:
        consumer.close()
    if producer is not None:
        producer.flush(timeout=5)
        producer.close()


if __name__ == "__main__":
    main()
