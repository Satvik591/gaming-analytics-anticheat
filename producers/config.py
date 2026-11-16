"""
Shared configuration and utilities for all producers.
Supports both confluent_kafka and kafka-python-ng.
"""
import os
import json
from dotenv import load_dotenv

load_dotenv()

# ── Kafka Config ────────────────────────────────────────────
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

KAFKA_CONFIG = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "client.id": "gaming-producer",
    "acks": "all",
    "retries": 3,
    "linger.ms": 5,
    "batch.size": 16384,
}

SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")

# ── Kafka Topics ────────────────────────────────────────────
TOPICS = {
    "player_events": "player-events",
    "match_logs":    "match-logs",
    "chat":          "chat-messages",
    "purchases":     "purchases",
    "game_state":    "game-state",
    "fraud_alerts":  "fraud-alerts",
}

# ── Simulation Config ───────────────────────────────────────
EVENTS_PER_SECOND    = int(os.getenv("EVENTS_PER_SECOND", 15))
FRAUD_INJECTION_RATE = float(os.getenv("FRAUD_INJECTION_RATE", 0.05))
NUM_PLAYERS          = int(os.getenv("NUM_PLAYERS", 1000))
NUM_MATCHES          = int(os.getenv("NUM_MATCHES", 50))

# ── Game Constants ──────────────────────────────────────────
MAPS        = ["Dust2", "Inferno", "Mirage", "Nuke", "Overpass", "Vertigo", "Anubis"]
MATCH_MODES = ["ranked", "casual", "tournament", "deathmatch"]
REGIONS     = ["NA", "EU", "APAC", "SA", "OCE", "ME"]
ITEM_TYPES  = ["skin", "weapon", "battlepass", "currency", "emote", "spray"]
CHAT_CHANNELS = ["team", "global", "whisper"]
EVENT_TYPES   = ["kill", "death", "move", "ability_use", "disconnect", "connect",
                  "match_start", "match_end", "respawn", "item_pickup"]


# ── Universal Producer Wrapper ──────────────────────────────
class UniversalKafkaProducer:
    """Provides a unified API regardless of whether confluent_kafka or kafka-python-ng is installed."""
    def __init__(self, config=None):
        try:
            from confluent_kafka import Producer as ConfluentProducer
            self.backend = "confluent"
            self._producer = ConfluentProducer(config or KAFKA_CONFIG)
        except ImportError:
            from kafka import KafkaProducer
            self.backend = "kafka-python"
            self._producer = KafkaProducer(
                bootstrap_servers=[BOOTSTRAP_SERVERS],
                acks="all",
                retries=3,
                linger_ms=5,
                max_request_size=1048576,
            )

    def produce(self, topic, key=None, value=None, callback=None):
        if self.backend == "confluent":
            self._producer.produce(topic=topic, key=key, value=value, callback=callback)
        else:
            if isinstance(key, str):
                key = key.encode("utf-8")
            if isinstance(value, str):
                value = value.encode("utf-8")
            future = self._producer.send(topic, key=key, value=value)
            if callback:
                future.add_callback(lambda record_metadata: callback(None, record_metadata))
                future.add_errback(lambda exc: callback(exc, None))

    def poll(self, timeout=0):
        if self.backend == "confluent":
            self._producer.poll(timeout)

    def flush(self):
        self._producer.flush()


def get_producer(config=None):
    return UniversalKafkaProducer(config)
