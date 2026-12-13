"""
Connection to the engine. The simulator hands over one tick's commands and gets back ALL the events those commands
produced (lockstep, SIMULATION.md §1).

When a tick is finished is worked out exactly from the event stream; no extra "barrier" message is needed. The
engine processes commands in order, and the LAST event of each command is recognisable:
  NewOrder: OrderRejected                                  | rejected
            the last TradeExecuted (taker fully filled)    |
            OrderRested                                    | the remainder rested
            OrderCancelled(SELF_TRADE_PREVENTION / NO_LIQUIDITY)
  Cancel  : OrderCancelled(USER_REQUESTED) | CancelRejected
Once all of a tick's commands are finished, all of their events have been received.
"""
from __future__ import annotations

import time
from collections import Counter
from typing import Protocol

from . import messages
from .engine_ref import ReferenceEngine

ORDERS_TOPIC = "orders"
EVENTS_TOPIC = "engine-events"


class TickTracker:
    """Tracks which of a tick's commands are not finished yet."""

    def __init__(self, commands: list[dict]):
        self._new: dict[str, int] = {}        # clientOrderId → miktar (kabul/ret bekleniyor)
        self._takers: dict[int, list[int]] = {}   # orderId → [miktar, dolan]
        self._cancels: Counter[int] = Counter()
        for c in commands:
            if c["type"] == "NewOrder":
                if c["clientOrderId"] in self._new:
                    raise ValueError(f"clientOrderId repeated within a tick: {c['clientOrderId']}")
                self._new[c["clientOrderId"]] = c["quantity"]
            else:
                self._cancels[c["orderId"]] += 1
        self.open = len(commands)

    @property
    def done(self) -> bool:
        return self.open == 0

    def _finish_taker(self, order_id: int) -> None:
        del self._takers[order_id]
        self.open -= 1

    def feed(self, e: dict) -> None:
        t = e["type"]
        if t == "OrderAccepted":
            qty = self._new.pop(e["clientOrderId"], None)
            if qty is not None:
                self._takers[e["orderId"]] = [qty, 0]
        elif t == "OrderRejected":
            if self._new.pop(e["clientOrderId"], None) is not None:
                self.open -= 1
        elif t == "TradeExecuted":
            st = self._takers.get(e["takerOrderId"])
            if st is not None:
                st[1] += e["quantity"]
                if st[1] == st[0]:
                    self._finish_taker(e["takerOrderId"])
        elif t == "OrderRested":
            if e["orderId"] in self._takers:
                self._finish_taker(e["orderId"])
        elif t == "OrderCancelled":
            oid = e["orderId"]
            if e["reason"] != "USER_REQUESTED" and oid in self._takers:
                self._finish_taker(oid)
            elif e["reason"] == "USER_REQUESTED" and self._cancels[oid] > 0:
                self._cancels[oid] -= 1
                self.open -= 1
        elif t == "CancelRejected":
            if self._cancels[e["orderId"]] > 0:
                self._cancels[e["orderId"]] -= 1
                self.open -= 1


class Gateway(Protocol):
    symbol: str

    def execute(self, commands: list[dict]) -> list[dict]:
        """Feeds the commands to the engine in order and returns all the events they produced, in order."""
        ...

    def close(self) -> None: ...


class LocalGateway:
    """The Python reference engine. Only for tests and parameter tuning (see engine_ref)."""

    def __init__(self, symbol: str):
        self.symbol = symbol
        self.engine = ReferenceEngine(symbol)

    def execute(self, commands: list[dict]) -> list[dict]:
        events: list[dict] = []
        for c in commands:
            if c["symbol"] != self.symbol:
                raise ValueError(f"Command is for another symbol: {c['symbol']}")
            messages.check_ints(c)
            events.extend(self.engine.handle(c))
        return events

    def close(self) -> None:
        pass


class KafkaGateway:
    """
    The real path: commands to "orders" (key = symbol), events from "engine-events". The Java engine (EngineApp)
    must be running.

    Producer: the key is ALWAYS the symbol (the engine's per-symbol determinism relies on it; the engine stops if a
    symbol shows up on another partition) and enable.idempotence=true (retries never duplicate or reorder commands).
    Consumer: starts at the end of engine-events and only takes this symbol's events.
    """

    def __init__(self, bootstrap: str, symbol: str, timeout_s: float = 30.0):
        from confluent_kafka import Consumer, Producer, TopicPartition

        self.symbol = symbol
        self._key = symbol.encode()
        self._timeout_s = timeout_s
        self._delivery_error: Exception | None = None
        self.offsets: list[tuple[int, int]] = []   # (partition, offset) of every returned event, in order
        self._producer = Producer({
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 0,
        })
        self._consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": f"marketsim-{symbol}",   # never committed; only required by the client
            "enable.auto.commit": False,
            "fetch.wait.max.ms": 5,
            "fetch.min.bytes": 1,
        })
        md = self._consumer.list_topics(EVENTS_TOPIC, timeout=10)
        topic = md.topics.get(EVENTS_TOPIC)
        if topic is None or topic.error is not None:
            raise RuntimeError(f"Topic {EVENTS_TOPIC} does not exist. First run: docker compose up -d")
        # Fetch the end offsets EXPLICITLY and start there: OFFSET_END is resolved lazily and the first events could be missed.
        assignment = []
        for p in sorted(topic.partitions):
            _, high = self._consumer.get_watermark_offsets(TopicPartition(EVENTS_TOPIC, p), timeout=10)
            assignment.append(TopicPartition(EVENTS_TOPIC, p, high))
        self._consumer.assign(assignment)

    def _on_delivery(self, err, msg) -> None:
        if err is not None and self._delivery_error is None:
            self._delivery_error = RuntimeError(f"Failed to write command: {err}")

    def execute(self, commands: list[dict]) -> list[dict]:
        tracker = TickTracker(commands)
        for c in commands:
            if c["symbol"] != self.symbol:
                raise ValueError(f"Command is for another symbol: {c['symbol']}")
            self._producer.produce(ORDERS_TOPIC, key=self._key, value=messages.encode(c),
                                   on_delivery=self._on_delivery)
        remaining = self._producer.flush(self._timeout_s)
        if remaining or self._delivery_error is not None:
            raise self._delivery_error or RuntimeError(f"{remaining} commands could not be sent")

        events: list[dict] = []
        deadline = time.monotonic() + self._timeout_s
        while not tracker.done:
            if time.monotonic() > deadline:
                raise TimeoutError(
                    f"{self.symbol}: no result for {tracker.open} commands within {self._timeout_s} s. "
                    "Is EngineApp running? (mvn -q compile exec:exec)")
            # poll returns on the first message; consume(timeout=0) collects what has arrived without waiting.
            # (consume(n, timeout) waits the full timeout unless n messages arrive: +50 ms per tick.)
            first = self._consumer.poll(0.05)
            if first is None:
                continue
            for m in [first, *self._consumer.consume(num_messages=1000, timeout=0)]:
                if m.error() is not None:
                    raise RuntimeError(f"Failed to read engine-events: {m.error()}")
                if m.key() != self._key:
                    continue
                e = messages.decode(m.value())
                events.append(e)
                self.offsets.append((m.partition(), m.offset()))
                tracker.feed(e)
        return events

    def close(self) -> None:
        self._producer.flush(10)
        self._consumer.close()
