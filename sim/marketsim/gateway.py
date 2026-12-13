"""
Motora bağlantı. Simülatör bir tick'in komutlarını verir, o komutların ürettiği BÜTÜN olayları geri alır
(lockstep, SIMULATION.md §1).

Bir tick'in ne zaman bittiği olay akışından kesin olarak çıkarılır; ek "bariyer" mesajı gerekmez. Motor
komutları sırayla işler ve her komutun SON olayı tanınabilir:
  NewOrder: OrderRejected                                  | reddedildi
            son TradeExecuted (taker tamamen doldu)        |
            OrderRested                                    | kalanı deftere girdi
            OrderCancelled(SELF_TRADE_PREVENTION / NO_LIQUIDITY)
  Cancel  : OrderCancelled(USER_REQUESTED) | CancelRejected
Tick'in bütün komutları bittiğinde, onlara ait bütün olaylar alınmış demektir.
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
    """Bir tick'in komutlarından hangilerinin henüz bitmediğini izler."""

    def __init__(self, commands: list[dict]):
        self._new: dict[str, int] = {}        # clientOrderId → miktar (kabul/ret bekleniyor)
        self._takers: dict[int, list[int]] = {}   # orderId → [miktar, dolan]
        self._cancels: Counter[int] = Counter()
        for c in commands:
            if c["type"] == "NewOrder":
                if c["clientOrderId"] in self._new:
                    raise ValueError(f"Aynı tick'te tekrar eden clientOrderId: {c['clientOrderId']}")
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
        """Komutları sırayla motora verir, ürettikleri bütün olayları sırayla döndürür."""
        ...

    def close(self) -> None: ...


class LocalGateway:
    """Python referans motoru. Yalnızca testler ve parametre ayarı için (bkz. engine_ref)."""

    def __init__(self, symbol: str):
        self.symbol = symbol
        self.engine = ReferenceEngine(symbol)

    def execute(self, commands: list[dict]) -> list[dict]:
        events: list[dict] = []
        for c in commands:
            if c["symbol"] != self.symbol:
                raise ValueError(f"Komut başka sembol için: {c['symbol']}")
            messages.check_ints(c)
            events.extend(self.engine.handle(c))
        return events

    def close(self) -> None:
        pass


class KafkaGateway:
    """
    Gerçek yol: komutlar "orders"a (key = sembol), olaylar "engine-events"ten. Java motoru (EngineApp) çalışıyor olmalı.

    Producer: key HER ZAMAN sembol (motorun sembol başına determinizmi buna dayanır; motor başka partition'da
    görünen sembolde durur) ve enable.idempotence=true (yeniden denemede komut çiftlenmez, sırası bozulmaz).
    Consumer: engine-events'in sonuna konumlanır; yalnızca bu sembolün olaylarını alır.
    """

    def __init__(self, bootstrap: str, symbol: str, timeout_s: float = 30.0):
        from confluent_kafka import Consumer, Producer, TopicPartition

        self.symbol = symbol
        self._key = symbol.encode()
        self._timeout_s = timeout_s
        self._delivery_error: Exception | None = None
        self.offsets: list[tuple[int, int]] = []   # dönen her olayın (partition, offset)'i, sırayla
        self._producer = Producer({
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 0,
        })
        self._consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": f"marketsim-{symbol}",   # commit edilmez; yalnızca istemci şartı
            "enable.auto.commit": False,
            "fetch.wait.max.ms": 5,
            "fetch.min.bytes": 1,
        })
        md = self._consumer.list_topics(EVENTS_TOPIC, timeout=10)
        topic = md.topics.get(EVENTS_TOPIC)
        if topic is None or topic.error is not None:
            raise RuntimeError(f"{EVENTS_TOPIC} topic'i yok. Önce: docker compose up -d")
        # Bitiş offset'lerini AÇIKÇA alıp oradan başla: OFFSET_END tembel çözülür, ilk olaylar kaçabilirdi.
        assignment = []
        for p in sorted(topic.partitions):
            _, high = self._consumer.get_watermark_offsets(TopicPartition(EVENTS_TOPIC, p), timeout=10)
            assignment.append(TopicPartition(EVENTS_TOPIC, p, high))
        self._consumer.assign(assignment)

    def _on_delivery(self, err, msg) -> None:
        if err is not None and self._delivery_error is None:
            self._delivery_error = RuntimeError(f"Komut yazılamadı: {err}")

    def execute(self, commands: list[dict]) -> list[dict]:
        tracker = TickTracker(commands)
        for c in commands:
            if c["symbol"] != self.symbol:
                raise ValueError(f"Komut başka sembol için: {c['symbol']}")
            self._producer.produce(ORDERS_TOPIC, key=self._key, value=messages.encode(c),
                                   on_delivery=self._on_delivery)
        remaining = self._producer.flush(self._timeout_s)
        if remaining or self._delivery_error is not None:
            raise self._delivery_error or RuntimeError(f"{remaining} komut gönderilemedi")

        events: list[dict] = []
        deadline = time.monotonic() + self._timeout_s
        while not tracker.done:
            if time.monotonic() > deadline:
                raise TimeoutError(
                    f"{self.symbol}: {tracker.open} komutun sonucu {self._timeout_s} sn içinde gelmedi. "
                    "EngineApp çalışıyor mu? (mvn -q compile exec:exec)")
            # poll ilk mesajda döner; consume(timeout=0) gelmiş olanları beklemeden toplar.
            # (consume(n, timeout) ise n mesaj gelmedikçe timeout'un tamamını bekler: tick başına +50 ms.)
            first = self._consumer.poll(0.05)
            if first is None:
                continue
            for m in [first, *self._consumer.consume(num_messages=1000, timeout=0)]:
                if m.error() is not None:
                    raise RuntimeError(f"engine-events okunamadı: {m.error()}")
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
