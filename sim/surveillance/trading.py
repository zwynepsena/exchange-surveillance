"""
Manual order entry for the panel's Trade page (a demo, not part of the detector).

Orders go to the Kafka `orders` topic with key = symbol, exactly like the simulator's: they are in the journal and
survive an engine restart (replay). The engine is never called directly. The page's order book and event list are
rebuilt from `engine-events` with the shared marketcore book view, the same way the simulator and the detector see
the market.

Simulated symbols (SIM-*, LIVE-*) are refused: each simulated day uses its symbol exactly once, and a manual order
there would break its replay-equals-file guarantee.
"""
from __future__ import annotations

import re
import threading
import time
import uuid
from collections import deque
from decimal import Decimal, InvalidOperation

from marketcore.book_view import BookView
from marketcore.protocol import (BUY, EVENTS_TOPIC, LIMIT, MARKET, ORDERS_TOPIC, SELL, cancel, decode, encode,
                                 new_order)

TICK = Decimal("0.01")                  # 1 tick = 0.01 TRY
DEFAULT_SYMBOL = "DEMO-BTC-TRY"
RESERVED_PREFIXES = ("SIM", "LIVE")
_SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9._-]{0,31}$")


def symbol_error(symbol: str) -> str | None:
    if not _SYMBOL_RE.match(symbol):
        return "Symbol: 1-32 characters, A-Z, 0-9, '.', '_' or '-' (upper case)."
    if symbol.startswith(RESERVED_PREFIXES):
        return "SIM-* and LIVE-* symbols belong to the simulator; use another symbol (e.g. DEMO-BTC-TRY)."
    return None


def price_to_ticks(text: str) -> int:
    """'100.25' TRY → 10025 ticks. Refuses more than two decimals and non-positive prices."""
    try:
        d = Decimal(text.strip().replace(",", "."))
    except InvalidOperation:
        raise ValueError(f"Not a price: {text!r}") from None
    if d <= 0:
        raise ValueError("Price must be positive.")
    ticks = d / TICK
    if ticks != ticks.to_integral_value():
        raise ValueError("Price must be a multiple of 0.01 TRY (1 tick).")
    return int(ticks)


def ticks_to_try(ticks: int | None) -> float | None:
    return None if ticks is None else float(Decimal(ticks) * TICK)


class KafkaUnavailable(RuntimeError):
    pass


class DemoMarket:
    """
    Follows engine-events from the beginning for non-simulated symbols (filtered by message key, so the millions of
    simulator events are skipped without parsing) and sends commands to `orders`.
    """

    def __init__(self, bootstrap: str, history: int = 300):
        from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, Producer, TopicPartition
        self.bootstrap = bootstrap
        self._init_state(history)
        try:
            self._consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"trade-{uuid.uuid4().hex[:8]}",
                                       "enable.auto.commit": False})
            parts = self._consumer.list_topics(EVENTS_TOPIC, timeout=5).topics[EVENTS_TOPIC].partitions
            if not parts:
                raise KafkaUnavailable(f"Topic {EVENTS_TOPIC} has no partitions (did kafka-init run?).")
            self._end = {}
            assignment = []
            for p in parts:
                _, high = self._consumer.get_watermark_offsets(TopicPartition(EVENTS_TOPIC, p), timeout=5)
                self._end[p] = high
                assignment.append(TopicPartition(EVENTS_TOPIC, p, OFFSET_BEGINNING))
            self._consumer.assign(assignment)
        except (KafkaException, KeyError) as e:
            raise KafkaUnavailable(f"Kafka is not reachable at {bootstrap}: {e}") from e
        self._position = {p: 0 for p in self._end}
        self._producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all"})
        threading.Thread(target=self._loop, daemon=True).start()

    def _init_state(self, history: int) -> None:
        self.lock = threading.Lock()
        self.books: dict[str, BookView] = {}
        self.events: dict[str, deque] = {}
        self._history = history
        self._responses: dict[str, dict] = {}          # clientOrderId → OrderAccepted / OrderRejected
        self._cancel_results: dict[int, dict] = {}     # orderId → OrderCancelled(USER_REQUESTED) / CancelRejected

    # ------------------------------------------------------------------ reading

    def caught_up(self) -> float:
        """Share of the engine-events backlog (as it was at start) already read: 1.0 = live."""
        total = sum(self._end.values())
        done = sum(min(self._position[p], self._end[p]) for p in self._end)
        return 1.0 if total == 0 else done / total

    def _loop(self) -> None:
        while True:
            for m in self._consumer.consume(2000, timeout=0.5):
                if m.error():
                    continue
                self._position[m.partition()] = m.offset() + 1
                key = (m.key() or b"").decode()
                if key.startswith(RESERVED_PREFIXES):
                    continue
                self._apply(decode(m.value()))

    def _apply(self, e: dict) -> None:
        sym = e["symbol"]
        with self.lock:
            book = self.books.setdefault(sym, BookView(sym, trade_history=50))
            book.apply(e)
            self.events.setdefault(sym, deque(maxlen=self._history)).append(e)
            if e["type"] in ("OrderAccepted", "OrderRejected"):
                self._responses[e["clientOrderId"]] = e
            elif e["type"] == "CancelRejected" or (e["type"] == "OrderCancelled" and e.get("reason") == "USER_REQUESTED"):
                self._cancel_results[e["orderId"]] = e

    def snapshot(self, symbol: str, levels: int = 10) -> dict:
        with self.lock:
            book = self.books.get(symbol)
            events = list(self.events.get(symbol, ()))
            if book is None:
                return {"bids": [], "asks": [], "events": [], "last": None}
            return {"bids": book.depth(BUY, levels), "asks": book.depth(SELL, levels), "events": events[::-1],
                    "last": book.last_trade_price}

    # ------------------------------------------------------------------ sending

    def _send(self, symbol: str, cmd: dict) -> None:
        errors = []
        self._producer.produce(ORDERS_TOPIC, key=symbol, value=encode(cmd),
                               on_delivery=lambda err, msg: errors.append(err) if err else None)
        if self._producer.flush(5) > 0:
            raise KafkaUnavailable("Kafka did not confirm the order within 5 s.")
        if errors:
            raise KafkaUnavailable(f"Kafka refused the order: {errors[0]}")

    def submit_order(self, symbol: str, account_id: int, side: str, order_type: str, price_ticks: int,
                     quantity: int, wait_s: float = 5.0, client_order_id: str | None = None
                     ) -> tuple[str, dict | None]:
        """Sends a NewOrder; returns (clientOrderId, the engine's OrderAccepted/OrderRejected or None on timeout).
        clientOrderId is a fresh UUID unless one is given (the page's "resend" button reuses one to show the engine's
        duplicate rejection)."""
        if side not in (BUY, SELL) or order_type not in (LIMIT, MARKET):
            raise ValueError("side must be BUY/SELL and type LIMIT/MARKET")
        cid = client_order_id or str(uuid.uuid4())
        with self.lock:
            self._responses.pop(cid, None)                 # a resend must wait for its own response
        price = 0 if order_type == MARKET else price_ticks
        self._send(symbol, new_order(symbol, int(time.time() * 1000), account_id, cid, side, order_type, price,
                                     quantity))
        return cid, self._wait(lambda: self._responses.get(cid), wait_s)

    def submit_cancel(self, symbol: str, order_id: int, wait_s: float = 5.0) -> dict | None:
        with self.lock:
            self._cancel_results.pop(order_id, None)       # an older result for this id must not count
        self._send(symbol, cancel(symbol, int(time.time() * 1000), order_id))
        return self._wait(lambda: self._cancel_results.get(order_id), wait_s)

    def _wait(self, get, wait_s: float):
        deadline = time.monotonic() + wait_s
        while time.monotonic() < deadline:
            with self.lock:
                r = get()
            if r is not None:
                return r
            time.sleep(0.05)
        return None
