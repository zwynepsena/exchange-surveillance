"""
B5: real-time detection. Reads engine-events, closes (account, 5-minute) windows with the same FeatureBuilder used
for training, scores each closed window with the frozen model and publishes alerts, with their reasons, to the
`alerts` topic.

  engine-events ──► Detector.process(event) ──► alerts (key = symbol)

`Detector` has no Kafka in it: `process` takes one event and returns the alerts it caused, so the same code scores a
day file offline (`score_events`) and the live stream (`run`). A test checks that both give identical alerts.

Alert JSON:
  {"v":1,"type":"Alert","symbol":..,"accountId":..,"windowStart":..,"windowEnd":..,"score":..,"threshold":..,
   "summary":"Account 123, 10:05-10:10: ...","reasons":[{"feature":..,"value":..,"shap":..,"text":..}],
   "model":"<sha256 prefix>"}
"""
from __future__ import annotations

import json
import logging
import signal
import time

import pandas as pd

from . import models
from .explain import Explainer, describe
from .features import FEATURE_COLUMNS, WINDOW_MS, FeatureBuilder

log = logging.getLogger("surveillance.live")

EVENTS_TOPIC = "engine-events"
ALERTS_TOPIC = "alerts"


class Detector:
    def __init__(self, frozen: dict | None = None, symbol_prefix: str = ""):
        if frozen is None:
            frozen, meta = models.load_verified()
            self.model_id = meta["sha256_16"]
        else:
            self.model_id = "unverified"
        self.scorer = frozen["scorer"]
        self.threshold = frozen["threshold"]
        self.explainer = Explainer(self.scorer.model)
        self.symbol_prefix = symbol_prefix
        self.builders: dict[str, FeatureBuilder] = {}
        self.windows_scored = 0

    def process(self, e: dict) -> list[dict]:
        sym = e["symbol"]
        if not sym.startswith(self.symbol_prefix):
            return []
        b = self.builders.get(sym)
        if b is None:
            b = self.builders[sym] = FeatureBuilder(sym)
        return self._score(b.feed(e))

    def finish(self, symbol: str | None = None) -> list[dict]:
        """Closes the open windows of one symbol (or all), e.g. at the end of a trading day."""
        out = []
        for sym in [symbol] if symbol else list(self.builders):
            b = self.builders.pop(sym, None)
            if b is not None:
                out += self._score(b.finish())
        return out

    def _score(self, rows: list[dict]) -> list[dict]:
        if not rows:
            return []
        df = pd.DataFrame(rows)
        X = df[list(FEATURE_COLUMNS)].astype("float64")
        s = self.scorer.score(X)
        self.windows_scored += len(rows)
        hits = [i for i in range(len(df)) if s[i] >= self.threshold]
        if not hits:
            return []
        shap = self.explainer.shap_values(X.iloc[hits])
        alerts = []
        for j, i in enumerate(hits):
            r, x = df.iloc[i], X.iloc[i]
            reasons = self.explainer.reasons(x, shap[j])
            alerts.append({"v": 1, "type": "Alert", "symbol": r["symbol"], "accountId": int(r["account_id"]),
                           "windowStart": int(r["window_start"]), "windowEnd": int(r["window_start"]) + WINDOW_MS,
                           "score": round(float(s[i]), 4), "threshold": round(self.threshold, 4),
                           "summary": describe(int(r["account_id"]), int(r["window_start"]), x, reasons),
                           "reasons": reasons, "model": self.model_id})
        return alerts


def score_events(events, frozen: dict | None = None) -> list[dict]:
    """Offline: runs a whole event sequence through the Detector."""
    d = Detector(frozen)
    out = []
    for e in events:
        out += d.process(e)
    return out + d.finish()


def run(bootstrap: str = "localhost:9092", group: str = "surveillance", symbol_prefix: str = "",
        from_beginning: bool = False, idle_close_s: float = 10.0) -> None:
    """Live loop. A symbol with no events for idle_close_s seconds has its open windows closed and scored."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition

    detector = Detector(symbol_prefix=symbol_prefix)
    # No consumer-group membership: partitions are assigned directly and nothing is committed. A group join made
    # the broker's group coordinator spin (JoinGroup timeouts, ~90 % broker CPU) and slowed the engine's commits.
    # The detector keeps its window state in memory anyway, so a restart starts over (from the end, or the start).
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": group, "enable.auto.commit": False})
    parts = consumer.list_topics(EVENTS_TOPIC, timeout=10).topics[EVENTS_TOPIC].partitions
    assignment = []
    for p in parts:
        _, high = consumer.get_watermark_offsets(TopicPartition(EVENTS_TOPIC, p), timeout=10)
        assignment.append(TopicPartition(EVENTS_TOPIC, p, OFFSET_BEGINNING if from_beginning else high))
    consumer.assign(assignment)
    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all"})
    stop = False

    def _stop(*_):
        nonlocal stop
        stop = True
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    last_seen: dict[str, float] = {}
    published = 0
    log.info("Detector running: model %s, threshold %.4f, %s → %s", detector.model_id, detector.threshold,
             EVENTS_TOPIC, ALERTS_TOPIC)
    try:
        while not stop:
            msgs = consumer.consume(500, timeout=0.5)
            alerts = []
            for m in msgs:
                if m.error():
                    log.warning("Kafka error: %s", m.error())
                    continue
                e = json.loads(m.value())
                alerts += detector.process(e)
                last_seen[e["symbol"]] = time.monotonic()
            now = time.monotonic()
            for sym in [s for s, t in last_seen.items() if now - t > idle_close_s]:
                alerts += detector.finish(sym)
                del last_seen[sym]
            for a in alerts:
                producer.produce(ALERTS_TOPIC, key=a["symbol"], value=json.dumps(a, ensure_ascii=False))
                log.info("ALERT %s", a["summary"])
            published += len(alerts)
            producer.poll(0)
    finally:
        producer.flush(10)
        consumer.close()
        log.info("Detector stopped: %d windows scored, %d alerts published", detector.windows_scored, published)
