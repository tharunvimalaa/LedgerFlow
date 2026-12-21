"""A fresh, explicitly disposable Kafka broker for one distributed trial (Stage 2H.0, ADR-0023).

Configured like the `distributed` profile of infra/compose.yaml (single KRaft broker+controller, no auto-created
topics, the contract topics created explicitly with the same settings as `kafka-init`, the same CPU, memory and heap
limits, the image pinned in pom.xml), but as a container of its own: `ledgerflow-bench-<run-id>-kafka` with its own
volume, the trial label, a random cluster id, and a loopback-only port. The live `ledgerflow-kafka` container and
`ledgerflow-kafkadata` volume are never named, inspected or touched (the isolation guard refuses those names).
"""

import base64
import re
import time
import uuid

from . import ROOT
from .kafkacheck import kafka_topic_id_to_uuid
from .dockerdb import destroy, free_port, owned, refuse_existing
from .isolation import COMPONENT_LABEL, LABEL, PREFIX, require_bench_name, require_bench_port
from .shell import CommandError, run

TOPICS = ("ledger.invoice.v1", "ledger.payment.v1")
# The same values as infra/compose.yaml's kafka-init and LedgerTopics (events module).
TOPIC_CONFIG = (("cleanup.policy", "delete"), ("retention.ms", "604800000"), ("retention.bytes", "67108864"),
                ("segment.bytes", "16777216"), ("max.message.bytes", "4096"), ("min.insync.replicas", "1"))
PARTITIONS = 8
TOOLS = "/opt/kafka/bin/"


def kafka_image():
    m = re.search(r"<ledgerflow\.kafka\.image>([^<]+)<", (ROOT / "pom.xml").read_text(encoding="utf-8"))
    if not m:
        raise CommandError("ledgerflow.kafka.image not found in pom.xml")
    return m.group(1)


class DisposableKafka:
    def __init__(self, run_id, image=None, cpus="1", memory="1g", heap="-Xms256m -Xmx512m", docker=run):
        self.run_id = run_id
        self.name = require_bench_name(PREFIX + run_id + "-kafka")
        self.volume = require_bench_name(PREFIX + run_id + "-kafka")
        self.image = image or kafka_image()
        self.cpus, self.memory, self.heap = cpus, memory, heap
        self.docker = docker
        self.port = None
        self.cluster_id = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode("ascii").rstrip("=")
        self.created = False
        self.keep_volume = False

    @property
    def bootstrap(self):
        return "127.0.0.1:%d" % self.port

    def environment(self):
        return {
            "KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller", "CLUSTER_ID": self.cluster_id,
            "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
            "KAFKA_LISTENERS": "INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:9094",
            "KAFKA_ADVERTISED_LISTENERS": "INTERNAL://localhost:9092,EXTERNAL://127.0.0.1:%d" % self.port,
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT",
            "KAFKA_INTER_BROKER_LISTENER_NAME": "INTERNAL", "KAFKA_LOG_DIRS": "/var/lib/kafka/data",
            "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
            "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS": "8", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
            "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1", "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR": "1",
            "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR": "1", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
            "KAFKA_LOG_SEGMENT_BYTES": "16777216", "KAFKA_LOG_RETENTION_HOURS": "168", "KAFKA_HEAP_OPTS": self.heap,
        }

    def start(self, timeout=180):
        self.port = require_bench_port(free_port())
        refuse_existing(self.docker, self.name, self.volume)
        self.docker(["docker", "volume", "create", "--label", "%s=%s" % (LABEL, self.run_id),
                     "--label", "%s=kafka" % COMPONENT_LABEL, self.volume])
        self.created = True
        args = ["docker", "run", "-d", "--name", self.name, "--label", "%s=%s" % (LABEL, self.run_id),
                "--label", "%s=kafka" % COMPONENT_LABEL, "--cpus", self.cpus, "--memory", self.memory,
                "-p", "127.0.0.1:%d:9094" % self.port, "-v", "%s:/var/lib/kafka/data" % self.volume]
        for k, v in sorted(self.environment().items()):
            args += ["-e", "%s=%s" % (k, v)]
        self.docker(args + [self.image])
        deadline = time.monotonic() + timeout
        while True:
            try:
                self.exec_tool("kafka-broker-api-versions.sh", "--bootstrap-server", "localhost:9092", timeout=30)
                break
            except CommandError:
                if time.monotonic() > deadline:
                    raise CommandError("broker %s not ready after %ss" % (self.name, timeout))
                time.sleep(1)
        self.create_topics()

    def exec_tool(self, tool, *args, timeout=60):
        return self.docker(["docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xms32m -Xmx128m", self.name, TOOLS + tool]
                           + list(args), timeout=timeout)

    def create_topics(self):
        for topic in TOPICS:
            cmd = ["kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--create", "--if-not-exists",
                   "--topic", topic, "--partitions", str(PARTITIONS), "--replication-factor", "1"]
            for k, v in TOPIC_CONFIG:
                cmd += ["--config", "%s=%s" % (k, v)]
            self.exec_tool(*cmd)
        self.layout = self.describe_topics()
        for topic in TOPICS:
            d = self.layout.get(topic) or {}
            if d.get("partitions") != PARTITIONS or d.get("replication_factor") != 1:
                raise CommandError("topic %s has the wrong layout on %s: %s" % (topic, self.name, d))
            if not d.get("topic_id"):
                raise CommandError("topic %s on %s has no readable topic id: %s" % (topic, self.name, d))

    def describe_topics(self):
        out = self.exec_tool("kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--describe",
                             "--topic", ",".join(TOPICS))
        return parse_topic_description(out)

    def data_bytes(self):
        """Bytes under the broker's log directory (segments, indexes, the offsets topic)."""
        try:
            out = self.docker(["docker", "exec", self.name, "du", "-sb", "/var/lib/kafka/data"], timeout=30)
            return int(out.split()[0])
        except (CommandError, ValueError, IndexError):
            return None

    def owned(self):
        return owned(self.docker, self.name, self.run_id)

    def destroy(self):
        return destroy(self.docker, self.name, self.volume, self.run_id, self.created, keep_volume=self.keep_volume)


def parse_topic_description(text):
    """{topic: {"partitions": n, "replication_factor": r, "topic_id": uuid-or-None, "topic_id_kafka": text}} from
    `kafka-topics.sh --describe`. The id is converted from Kafka's base64 form to the UUID form the consumer stamps."""
    out = {}
    for line in text.splitlines():
        m = re.search(r"Topic:\s*(\S+)\s.*PartitionCount:\s*(\d+)\s.*ReplicationFactor:\s*(\d+)", line)
        if m:
            tid = re.search(r"TopicId:\s*(\S+)", line)
            out[m.group(1)] = {"partitions": int(m.group(2)), "replication_factor": int(m.group(3)),
                               "topic_id_kafka": tid.group(1) if tid else None,
                               "topic_id": kafka_topic_id_to_uuid(tid.group(1)) if tid else None}
    return out


def topic_ids(layout):
    """{topic: UUID-form id} of a verified layout, or None if any id is missing."""
    ids = {t: (layout or {}).get(t, {}).get("topic_id") for t in TOPICS}
    return ids if all(ids.values()) else None
