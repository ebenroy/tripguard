"""Shared Kafka helper for TripGuard Python apps (copied into each app folder by tools/sync_shared.py).

- SASL/SCRAM over SASL_PLAINTEXT or SASL_SSL, all settings from ENV (set in Condense's masked ENV panel)
- reconnect / retry handled by librdkafka; poll loop never dies on a bad message
- LOCAL_DRY_RUN=1: read JSON lines {"topic","key","value"} from stdin, write the same to stdout
  (lets us chain apps on a laptop with pipes, no Kafka needed). Every input line is also passed
  through (LOCAL_PASSTHROUGH=1, default) so a chain  sim | a | b | c  sees all topics at the end.
"""
from __future__ import annotations

import json
import os
import signal
import sys
import time
from typing import Callable, Iterable

DRY = os.getenv("LOCAL_DRY_RUN") == "1"
if DRY:  # pipes on Windows default to cp1252; the simulator writes UTF-8 (e.g. "→" in place names)
    sys.stdin.reconfigure(encoding="utf-8")
    sys.stdout.reconfigure(encoding="utf-8")
PASSTHROUGH = os.getenv("LOCAL_PASSTHROUGH", "1") == "1"
PREFIX = os.getenv("TOPIC_PREFIX", "owlcoders_")


def topic(name: str) -> str:
    """Full topic name with the team prefix (ACLs only allow prefixed topics)."""
    return name if name.startswith(PREFIX) else f"{PREFIX}{name}"


def _base_conf() -> dict:
    conf = {
        "bootstrap.servers": os.getenv("KAFKA_BROKERS") or os.getenv("KAFKA_BOOTSTRAP_SERVER_URL", "localhost:9092"),
        "security.protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        "client.id": os.getenv("APP_NAME", "tripguard"),
        "reconnect.backoff.ms": 500,
        "reconnect.backoff.max.ms": 15000,
    }
    if os.getenv("KAFKA_USERNAME"):
        conf.update({
            "sasl.mechanisms": os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            "sasl.username": os.getenv("KAFKA_USERNAME"),
            "sasl.password": os.getenv("KAFKA_PASSWORD", ""),
        })
    return conf


class Bus:
    """Minimal consume -> handle -> produce loop."""

    def __init__(self, app_name: str, in_topics: Iterable[str], group_suffix: str | None = None,
                 from_beginning: bool = False):
        self.app = app_name
        self.in_topics = [topic(t) for t in in_topics]
        self.running = True
        self.stats = {"in": 0, "out": 0, "errors": 0}
        signal.signal(signal.SIGTERM, lambda *_: self.stop())
        if DRY:
            self.producer = None
            self.consumer = None
            return
        from confluent_kafka import Consumer, Producer  # imported lazily so dry-run needs no deps

        # no compression: the Node simulator (kafkajs) cannot read LZ4 and its command consumer would crash
        pconf = _base_conf() | {"linger.ms": 20, "acks": "1"}
        self.producer = Producer(pconf)
        cconf = _base_conf() | {
            "group.id": topic(group_suffix or app_name),  # group ACL is prefix-based too
            "auto.offset.reset": "earliest" if from_beginning else "latest",
            "enable.auto.commit": True,
            "session.timeout.ms": 30000,
        }
        self.consumer = Consumer(cconf)
        self.consumer.subscribe(self.in_topics)

    def stop(self):
        self.running = False

    def send(self, topic_name: str, key: str | None, value: dict):
        t = topic(topic_name)
        self.stats["out"] += 1
        if DRY:
            sys.stdout.write(json.dumps({"topic": t, "key": key, "value": value}) + "\n")
            sys.stdout.flush()  # keep the offline closed loop responsive
            return
        try:
            self.producer.produce(t, key=(key or "").encode(), value=json.dumps(value).encode())
            self.producer.poll(0)
        except BufferError:
            self.producer.poll(1)
            self.producer.produce(t, key=(key or "").encode(), value=json.dumps(value).encode())

    def run(self, handler: Callable[[str, str | None, dict], None], on_idle: Callable[[], None] | None = None,
            idle_every_s: float = 5.0):
        """handler(topic, key, value). on_idle is called periodically (timers, heartbeats)."""
        last_idle = time.time()
        log(self.app, f"started dry={DRY} in={self.in_topics}")
        if DRY:
            for line in sys.stdin:
                line = line.strip()
                if not line.startswith("{"):
                    continue
                if PASSTHROUGH:  # offline chaining: forward every input so later apps see all topics
                    sys.stdout.write(line + "\n")
                    sys.stdout.flush()
                try:
                    m = json.loads(line)
                    if m.get("topic") not in self.in_topics:
                        continue
                    self.stats["in"] += 1
                    handler(m["topic"], m.get("key"), m["value"])
                except Exception as e:  # noqa: BLE001
                    self.stats["errors"] += 1
                    log(self.app, f"bad message: {e}")
                if on_idle and time.time() - last_idle > idle_every_s:
                    on_idle(); last_idle = time.time()
            if on_idle:
                on_idle()
            return
        while self.running:
            msg = self.consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    self.stats["errors"] += 1
                    log(self.app, f"kafka error: {msg.error()}")
                else:
                    try:
                        self.stats["in"] += 1
                        key = msg.key().decode() if msg.key() else None
                        handler(msg.topic(), key, json.loads(msg.value()))
                    except Exception as e:  # noqa: BLE001
                        self.stats["errors"] += 1
                        log(self.app, f"handler error: {e}")
            if time.time() - last_idle > idle_every_s:
                last_idle = time.time()
                if on_idle:
                    on_idle()
                log(self.app, f"stats {self.stats}")
        self.consumer.close()
        self.producer.flush(5)


def log(app: str, msg: str):
    sys.stderr.write(f"[{app}] {msg}\n")
    sys.stderr.flush()
