"""
================================================================================
Module:       kafka_events.py
Role:         3-Node Apache Kafka Event Bus Producer, Admin & Timeline Reader
Spec / ADRs:  NFL/SPEC.md (v4.1 | ADR-014, ADR-015, ADR-018)
Model:        None (Deterministic Distributed Event Infrastructure)
Integrations: 3-Node Homelab Apache Kafka 4.0.0 KRaft Cluster (kafka_2.13-4.0.0),
              confluent-kafka (librdkafka standard Apache Kafka wire protocol),
              NFL/.env (KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC)
Description:  Manages the `nfl.game.events` Kafka topic with 3 partitions,
              3x replication across the homelab KRaft cluster, and 24-hour
              retention (`retention.ms=86400000`). Provides:
                1. Non-blocking event publishing keyed by `game_id` so every
                   play highlight and quarter milestone for a matchup stays in
                   strict chronological order on one partition.
                2. Fast high-watermark partition scanning (`fetch_game_timeline`)
                   so SportscasterAgent can reconstruct a game's entire Q1-Q4
                   highlight reel in milliseconds at game end (`FINAL`).
Usage:        python3 -u NFL/kafka_events.py --test
              python3 -u NFL/kafka_events.py --reset-topic
              python3 -u NFL/kafka_events.py --timeline <game_id>
================================================================================
"""

import argparse
import json
import os
import time
import uuid

from vault_config import load_dotenv_file

try:
    from confluent_kafka import Consumer, KafkaException, OFFSET_BEGINNING, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic
except ImportError as exc:
    raise RuntimeError(
        "The 'confluent-kafka' package is not installed in your active virtualenv. "
        "Run: pip install confluent-kafka"
    ) from exc

DEFAULT_KAFKA_TOPIC = "nfl.game.events"
RETENTION_24H_MS = "86400000"  # 24-hour retention (1 day)
SELFTEST_GAME_ID = "__selftest__"


class KafkaEventBus:
    """Kafka producer, topic provisioner, and per-game chronological timeline reader."""

    def __init__(self, bootstrap_servers: str, topic: str = DEFAULT_KAFKA_TOPIC):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self._producer: Producer | None = None

    # -------------------------------------------------------------------------
    # Environment Factory Constructor
    # Loads KAFKA_BOOTSTRAP_SERVERS and KAFKA_TOPIC from git-ignored NFL/.env.
    # -------------------------------------------------------------------------
    @classmethod
    def from_env(cls) -> "KafkaEventBus":
        """Initialize KafkaEventBus using broker coordinates in NFL/.env."""
        load_dotenv_file()
        servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "").strip()
        if not servers:
            raise RuntimeError(
                "KAFKA_BOOTSTRAP_SERVERS is not set in NFL/.env "
                "(e.g., KAFKA_BOOTSTRAP_SERVERS=kubnode1:9092,kubnode2:9092,kubnode3:9092)."
            )
        topic = os.environ.get("KAFKA_TOPIC", DEFAULT_KAFKA_TOPIC).strip() or DEFAULT_KAFKA_TOPIC
        return cls(bootstrap_servers=servers, topic=topic)

    # -------------------------------------------------------------------------
    # Lazy High-Durability Kafka Producer (acks=all)
    # Reuses a single librdkafka Producer that waits for full replica acks.
    # -------------------------------------------------------------------------
    def _get_producer(self) -> Producer:
        """Return or initialize the shared confluent-kafka Producer instance."""
        if self._producer is None:
            self._producer = Producer({
                "bootstrap.servers": self.bootstrap_servers,
                "client.id": "nfl-live-producer",
                "acks": "all",
            })
        return self._producer

    # -------------------------------------------------------------------------
    # Cluster Health Check & 24-Hour Topic Provisioner
    # Connects to the 3-node KRaft cluster and creates `nfl.game.events` with
    # 3 partitions, 3x replication, and 24-hour retention if not already present.
    # -------------------------------------------------------------------------
    def ensure_topic_exists(
        self, num_partitions: int = 3, desired_replication: int = 3
    ) -> dict[str, int]:
        """Verify cluster connectivity and create `nfl.game.events` (24h retention) if missing."""
        admin = AdminClient({"bootstrap.servers": self.bootstrap_servers})
        cluster_meta = admin.list_topics(timeout=10)
        broker_list = [f"{b.host}:{b.port}" for b in cluster_meta.brokers.values()]
        broker_count = max(len(broker_list), 1)
        rep_factor = min(desired_replication, broker_count)

        print(
            f"  [KAFKA] Connected to {broker_count}-broker cluster: {', '.join(sorted(broker_list))}"
        )

        if self.topic in cluster_meta.topics and cluster_meta.topics[self.topic].error is None:
            part_count = len(cluster_meta.topics[self.topic].partitions)
            print(
                f"  [KAFKA] Topic '{self.topic}' ready (partitions={part_count}, retention=24h)"
            )
            return {"brokers": broker_count, "partitions": part_count}

        new_topic = NewTopic(
            topic=self.topic,
            num_partitions=num_partitions,
            replication_factor=rep_factor,
            config={"retention.ms": RETENTION_24H_MS},
        )
        futures = admin.create_topics([new_topic])
        for topic_name, future in futures.items():
            try:
                future.result(timeout=10)
                print(
                    f"  [KAFKA] Created topic '{topic_name}' "
                    f"(partitions={num_partitions}, replication={rep_factor}, retention.ms={RETENTION_24H_MS})"
                )
            except KafkaException as exc:
                # Ignore TOPIC_ALREADY_EXISTS race condition
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    raise

        return {"brokers": broker_count, "partitions": num_partitions}

    # -------------------------------------------------------------------------
    # Keyed Game Event Publisher (Strict Per-Game Ordering)
    # Publishes PLAY_HIGHLIGHT, QUARTER_MILESTONE, and QUARTER_SUMMARY events
    # using `game_id` as the Kafka partition key so one game's storyline always
    # lands in chronological order on the same partition.
    # -------------------------------------------------------------------------
    def publish_event(self, game_id: str, category: str, payload: dict) -> None:
        """Publish a JSON event keyed by `game_id` so per-game events stay strictly ordered."""
        producer = self._get_producer()
        envelope = {
            "event_id": uuid.uuid4().hex[:12],
            "ts": round(time.time(), 3),
            "game_id": game_id,
            "category": category,
            **payload,
        }
        delivery_errors: list[str] = []

        def _on_delivery(err, msg) -> None:
            if err is not None:
                delivery_errors.append(str(err))

        producer.produce(
            topic=self.topic,
            key=game_id.encode("utf-8"),
            value=json.dumps(envelope).encode("utf-8"),
            on_delivery=_on_delivery,
        )
        producer.flush(timeout=5)
        if delivery_errors:
            raise RuntimeError(f"Kafka delivery failed: {delivery_errors[0]}")

    def close(self) -> None:
        """Flush any buffered messages and release the Kafka producer."""
        if self._producer is not None:
            self._producer.flush(timeout=5)
            self._producer = None

    # -------------------------------------------------------------------------
    # Reconstruct Chronological Game Timeline (Read-Only Kafka Scan)
    # Scans partitions from earliest offset up to current high-watermarks for a
    # single `game_id` so SportscasterAgent receives the distilled Q1-Q4 story.
    # -------------------------------------------------------------------------
    def fetch_game_timeline(self, game_id: str) -> list[dict]:
        """Scan `nfl.game.events` up to current high-watermarks and return events for `game_id`."""
        reader = Consumer({
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": f"nfl-timeline-reader-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        })
        events: list[dict] = []
        try:
            meta = reader.list_topics(topic=self.topic, timeout=10)
            if self.topic not in meta.topics:
                return []

            part_ids = sorted(meta.topics[self.topic].partitions.keys())
            for pid in part_ids:
                tp = TopicPartition(self.topic, pid, OFFSET_BEGINNING)
                low, high = reader.get_watermark_offsets(tp, timeout=5)
                if high <= low:
                    continue

                reader.assign([tp])
                while True:
                    msg = reader.poll(timeout=2.0)
                    if msg is None:
                        break
                    if msg.error():
                        break
                    raw_key = msg.key().decode("utf-8", errors="replace") if msg.key() else ""
                    if raw_key == game_id:
                        try:
                            record = json.loads(msg.value().decode("utf-8"))
                            events.append(record)
                        except json.JSONDecodeError:
                            pass
                    if msg.offset() >= high - 1:
                        break
        finally:
            reader.close()

        events.sort(key=lambda e: e.get("ts", 0))
        return events

    # -------------------------------------------------------------------------
    # Active Stream Game Discovery (Source-of-Truth Gate)
    # Lists only real `game_id`s currently present in the 24h Kafka topic so
    # standalone bulletin runs never backfill untracked games at extra token cost.
    # -------------------------------------------------------------------------
    def list_stream_games(self) -> dict[str, dict]:
        """Return {game_id: latest_snapshot} strictly from real events present in the Kafka stream."""
        reader = Consumer({
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": f"nfl-stream-inspector-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        })
        tracked: dict[str, dict] = {}
        try:
            meta = reader.list_topics(topic=self.topic, timeout=10)
            if self.topic not in meta.topics:
                return {}

            for pid in sorted(meta.topics[self.topic].partitions.keys()):
                tp = TopicPartition(self.topic, pid, OFFSET_BEGINNING)
                low, high = reader.get_watermark_offsets(tp, timeout=5)
                if high <= low:
                    continue

                reader.assign([tp])
                while True:
                    msg = reader.poll(timeout=2.0)
                    if msg is None or msg.error():
                        break
                    raw_key = msg.key().decode("utf-8", errors="replace") if msg.key() else ""
                    if raw_key and raw_key != SELFTEST_GAME_ID:
                        try:
                            rec = json.loads(msg.value().decode("utf-8"))
                            snap = rec.get("snapshot") or {
                                "game_id": raw_key,
                                "matchup": rec.get("matchup", raw_key),
                            }
                            tracked[raw_key] = snap
                        except json.JSONDecodeError:
                            pass
                    if msg.offset() >= high - 1:
                        break
        finally:
            reader.close()
        return tracked

    # -------------------------------------------------------------------------
    # Admin Topic Reset & Self-Test Utilities (--reset-topic / --test)
    # Recreates the topic cleanly across all 3 brokers or verifies a keyed
    # write-and-read round-trip against the KRaft cluster.
    # -------------------------------------------------------------------------
    def reset_topic(self) -> None:
        """Delete and recreate `nfl.game.events` cleanly across all active brokers (replication=3)."""
        admin = AdminClient({"bootstrap.servers": self.bootstrap_servers})
        meta = admin.list_topics(timeout=10)
        if self.topic in meta.topics:
            del_futures = admin.delete_topics([self.topic], operation_timeout=10)
            for _, fut in del_futures.items():
                fut.result(timeout=10)
            print(f"  [KAFKA] Deleted existing topic '{self.topic}'. Waiting 2s for propagation...")
            time.sleep(2.0)
        self.ensure_topic_exists(num_partitions=3, desired_replication=3)

    def run_self_test(self) -> None:
        """Publish and read back a synthetic ping record to verify 3-broker health."""
        info = self.ensure_topic_exists()
        marker = uuid.uuid4().hex[:8]
        self.publish_event(
            game_id=SELFTEST_GAME_ID,
            category="SELFTEST_PING",
            payload={"marker": marker, "note": "3-node homelab Kafka round-trip check"},
        )
        timeline = self.fetch_game_timeline(SELFTEST_GAME_ID)
        matched = [e for e in timeline if e.get("marker") == marker]
        assert matched, "Published self-test event was not found when reading back timeline!"
        print(
            f"  [KAFKA SELF-TEST] Published & read back keyed event (marker={marker}) "
            f"across {info['brokers']}-node cluster (topic='{self.topic}', 24h retention)!"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="3-Node Homelab Kafka Event Bus Helper")
    parser.add_argument("--test", action="store_true", help="Provision topic & verify 3-node round-trip")
    parser.add_argument(
        "--reset-topic",
        action="store_true",
        help="Purge and recreate nfl.game.events cleanly with 3x replication & 24h retention",
    )
    parser.add_argument("--timeline", type=str, default=None, help="Dump stored Kafka events for game_id")
    cli_args = parser.parse_args()

    bus = KafkaEventBus.from_env()
    if cli_args.reset_topic:
        bus.reset_topic()
    elif cli_args.test:
        bus.run_self_test()
    elif cli_args.timeline:
        items = bus.fetch_game_timeline(cli_args.timeline)
        print(f"Found {len(items)} event(s) for game_id={cli_args.timeline}:")
        for item in items:
            print(f"  {json.dumps(item)}")
    else:
        parser.print_help()
