"""Small Kafka helpers: topic (re)creation, offsets, lag."""
import time
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


def admin(cfg):
    return AdminClient({"bootstrap.servers": cfg["kafka_bootstrap"]})


def recreate_topics(cfg, timeout=60):
    """Delete (if present) and create the four topics so that every run starts from clean offsets."""
    a = admin(cfg)
    t = cfg["topics"]
    names = [t["raw"], t["clean"], t["metrics"], t["lsh"]]
    existing = set(a.list_topics(timeout=10).topics)
    todelete = [n for n in names if n in existing]
    if todelete:
        for n, f in a.delete_topics(todelete, operation_timeout=30).items():
            try:
                f.result()
            except Exception as e:  # noqa
                print("delete warning", n, e)
        t0 = time.time()
        while time.time() - t0 < timeout:
            if not (set(a.list_topics(timeout=10).topics) & set(todelete)):
                break
            time.sleep(0.5)
    P = int(cfg["partitions"])
    new = [NewTopic(t["raw"], P, 1), NewTopic(t["clean"], P, 1),
           NewTopic(t["metrics"], 1, 1), NewTopic(t["lsh"], 1, 1)]
    for n, f in a.create_topics(new).items():
        f.result()
    time.sleep(1.0)


def end_offsets(cfg, topic, consumer=None):
    """{partition: log_end_offset}"""
    c = consumer or Consumer({"bootstrap.servers": cfg["kafka_bootstrap"], "group.id": "offset-probe",
                              "enable.auto.commit": False})
    md = c.list_topics(topic, timeout=10).topics[topic]
    out = {}
    for p in md.partitions:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        out[p] = hi
    if consumer is None:
        c.close()
    return out


class LagProbe:
    """Keeps one consumer open to cheaply query log-end offsets for lag computation."""

    def __init__(self, cfg, topic):
        self.topic = topic
        self.c = Consumer({"bootstrap.servers": cfg["kafka_bootstrap"], "group.id": "lag-probe-" + topic,
                           "enable.auto.commit": False})
        md = self.c.list_topics(topic, timeout=10).topics[topic]
        self.parts = sorted(md.partitions)

    def end(self):
        return {p: self.c.get_watermark_offsets(TopicPartition(self.topic, p), timeout=10, cached=False)[1]
                for p in self.parts}

    def lag(self, consumed_next):
        """consumed_next: {partition: next offset to read}. Returns (total_lag, per-partition dict)."""
        end = self.end()
        per = {p: max(0, end[p] - consumed_next.get(p, 0)) for p in end}
        return sum(per.values()), per

    def close(self):
        self.c.close()
