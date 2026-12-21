"""The per-partition rule for "Kafka is drained" (Stage 2H.0 review, ADR-0023 section 8).

One definition, used by the drain (`DistributedSystem.drain`) and by the verdict (`report.judge`), applied to one
lag-monitor sample (`ConsumerLagMonitor`):

- the sample is complete: every partition of every contract topic, each exactly once, and no read error;
- each topic's current id equals the id recorded when the trial created the topic (the topic was not deleted and
  recreated during the trial);
- a partition with readable records (log start < log end) has a committed offset equal to its log end, whose stamp
  names the current topic id, and which does not carry the halt marker;
- a legitimately empty partition (log start = log end: nothing was ever readable) needs no committed offset; if it has
  one, the same stamp and halt rules apply and it must equal the log end.
"""

import base64
import uuid

TOPICS = ("ledger.invoice.v1", "ledger.payment.v1")
PARTITIONS = 8


def kafka_topic_id_to_uuid(text):
    """`kafka-topics.sh` prints a topic id in Kafka's form (URL-safe base64 of the 16 bytes, no padding); the consumer
    stamps the same id as a canonical UUID. Returns the UUID form, or None if `text` is not a Kafka id."""
    try:
        raw = base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
    except (ValueError, TypeError):
        return None
    return str(uuid.UUID(bytes=raw)) if len(raw) == 16 else None


def final_offsets_problems(sample, expected_topic_ids, topics=TOPICS, partitions=PARTITIONS):
    """Every reason `sample` does not show a fully drained group; [] if it does. `expected_topic_ids` maps each topic
    to its UUID-form id at creation; None means the ids were not recorded, which is itself a problem."""
    if not sample:
        return ["no lag-monitor sample"]
    if sample.get("error"):
        return ["the lag-monitor sample failed: %s" % sample["error"]]
    problems = []
    if not expected_topic_ids:
        problems.append("the topic ids at creation were not recorded, so topic identity cannot be verified")
    current = sample.get("topic_ids") or {}
    for t in topics:
        if current.get(t) is None:
            problems.append("%s: no current topic id in the sample" % t)
        elif expected_topic_ids and current.get(t) != expected_topic_ids.get(t):
            problems.append("%s: topic id changed during the trial (%s at creation, %s now)"
                            % (t, (expected_topic_ids or {}).get(t), current.get(t)))
    seen = {}
    for p in sample.get("partitions") or []:
        key = (p.get("topic"), p.get("partition"))
        seen[key] = seen.get(key, 0) + 1
    want = {(t, i) for t in topics for i in range(partitions)}
    missing = sorted(want - set(seen))
    if missing:
        problems.append("partitions missing from the sample: %s" % ", ".join("%s-%d" % k for k in missing))
    extra = sorted(k for k in seen if k not in want)
    if extra:
        problems.append("unexpected partitions in the sample: %s" % ", ".join("%s-%s" % k for k in extra))
    twice = sorted(k for k, n in seen.items() if n > 1)
    if twice:
        problems.append("partitions reported more than once: %s" % ", ".join("%s-%d" % k for k in twice))
    for p in sample.get("partitions") or []:
        name = "%s-%s" % (p.get("topic"), p.get("partition"))
        start, end, committed = p.get("start"), p.get("end"), p.get("committed")
        if not isinstance(start, int) or not isinstance(end, int):
            problems.append("%s: offsets not reported" % name)
            continue
        if p.get("topic_id") != current.get(p.get("topic")):
            problems.append("%s: partition topic id %s differs from the topic's %s" % (name, p.get("topic_id"),
                                                                                       current.get(p.get("topic"))))
        empty = start >= end
        if committed is None:
            if not empty:
                problems.append("%s: no committed offset, %d readable records" % (name, end - start))
            continue
        if committed != end:
            problems.append("%s: committed offset %s, log end %s" % (name, committed, end))
        if p.get("stamp") != "current":
            problems.append("%s: committed offset stamp is %s, not the current topic id" % (name, p.get("stamp")))
        if p.get("halted"):
            problems.append("%s: partition halted (offset regression marker in the committed stamp)" % name)
    return problems


def summary(sample, expected_topic_ids):
    """What the verdict records: the problems, and how each partition was classified."""
    parts = (sample or {}).get("partitions") or []
    return {"problems": final_offsets_problems(sample, expected_topic_ids),
            "partitions_checked": len(parts),
            "empty_partitions": sorted("%s-%s" % (p.get("topic"), p.get("partition")) for p in parts
                                       if isinstance(p.get("start"), int) and p.get("start") >= p.get("end", 0)),
            "expected_topic_ids": expected_topic_ids,
            "sample_t_epoch_ms": (sample or {}).get("t_epoch_ms"),
            "rule": "every partition: committed = log end, stamp names the current topic id, not halted; a partition "
                    "with log start = log end may have no commit; topic ids unchanged since creation"}
