package com.exchange.engine;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import com.exchange.engine.event.*;
import com.exchange.engine.model.Order;
import com.exchange.engine.model.OrderType;
import com.exchange.engine.model.Side;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * The matching engine. One instance serves one symbol (e.g. BTC/TRY).
 *
 * This class is NOT thread-safe and does not need to be: per decision 4 of the plan, a single thread calls the
 * engine for each symbol (KafkaCommandConsumer). So there are no locks, and the same order sequence always
 * produces the same result (determinism → replay is possible).
 *
 * DETERMINISM RULE: no logic in this class may depend on System.currentTimeMillis(), Random, HashMap iteration
 * order or anything similar.
 *
 * Tests: MatchingEngineContractTest and RandomizedEngineContractTest.
 *   mvn test -Dtest=TreeMapMatchingEngineTest
 *   mvn test -Dtest=TreeMapRandomizedEngineTest
 */
public final class MatchingEngine {

    private final String symbol;
    private final OrderBook book;
    private final EventListener listener;

    private long nextOrderId = 1;
    private long nextTradeId = 1;
    private long nextSequence = 1;

    /**
     * Accepted (accountId, clientOrderId) pairs, for all time (PLAN.md, decision 13).
     * Only contains/add are used; the set is NEVER ITERATED, so HashSet ordering cannot affect determinism.
     * It is not persisted either: replaying the same commands rebuilds the same set.
     */
    private final Set<ClientOrderKey> acceptedClientOrderIds = new HashSet<>();

    private record ClientOrderKey(long accountId, String clientOrderId) {
    }

    public MatchingEngine(String symbol, OrderBook book, EventListener listener) {
        this.symbol = Objects.requireNonNull(symbol, "symbol");
        this.book = Objects.requireNonNull(book, "book");
        this.listener = Objects.requireNonNull(listener, "listener");
    }

    public String symbol() {
        return symbol;
    }

    public OrderBook book() {
        return book;
    }

    /**
     * Processes a new order and returns the orderId assigned to it (an id is assigned even if it is rejected).
     *
     * Events produced, IN ORDER (all stamped with cmd.timestamp()):
     *   If invalid: OrderRejected                                  (nothing else happens)
     *     checked in order: INVALID_QUANTITY → INVALID_PRICE → DUPLICATE_CLIENT_ORDER_ID
     *     a rejected order uses no sequence number and does NOT use up its clientOrderId (it can be reused)
     *   If valid:   OrderAccepted
     *               → a TradeExecuted for every match
     *               → if stopped by self-trade:   OrderCancelled(SELF_TRADE_PREVENTION) (does NOT rest)
     *               → if LIMIT and remainder > 0: OrderRested   (and it is added to the book)
     *               → if MARKET and remainder > 0: OrderCancelled(NO_LIQUIDITY) (does NOT rest)
     */
    public long submit(NewOrderCommand cmd) {
        long orderId = nextOrderId++;
        long ts = cmd.timestamp();

        // 1 - Validation. A rejected order uses no sequence number and does not touch the book.
        if (cmd.quantity() <= 0) {
            listener.onEvent(new OrderRejected(symbol, ts, orderId, cmd.accountId(), cmd.clientOrderId(), RejectReason.INVALID_QUANTITY));
            return orderId;
        }
        if (cmd.type() == OrderType.LIMIT && cmd.price() <= 0) {
            listener.onEvent(new OrderRejected(symbol, ts, orderId, cmd.accountId(), cmd.clientOrderId(), RejectReason.INVALID_PRICE));
            return orderId;
        }

        ClientOrderKey key = new ClientOrderKey(cmd.accountId(), cmd.clientOrderId());
        if (acceptedClientOrderIds.contains(key)) {
            listener.onEvent(new OrderRejected(symbol, ts, orderId, cmd.accountId(), cmd.clientOrderId(),
                    RejectReason.DUPLICATE_CLIENT_ORDER_ID));
            return orderId;
        }

        // 2 - Acceptance
        acceptedClientOrderIds.add(key);
        long price = cmd.type() == OrderType.MARKET ? 0L : cmd.price();
        Order order = new Order(orderId, cmd.accountId(), cmd.side(), cmd.type(),
                price, cmd.quantity(), nextSequence++);
        listener.onEvent(new OrderAccepted(symbol, ts, orderId, order.accountId(), cmd.clientOrderId(), order.side(), order.type(),
                order.price(), order.originalQuantity(), order.sequence()));

        // 3 - Matching
        boolean selfTradeStopped = match(order, ts);

        // 4 - Remainder
        if (!order.isFilled()) {
            if (selfTradeStopped) {
                listener.onEvent(new OrderCancelled(symbol, ts, orderId, order.remainingQuantity(),
                        CancelReason.SELF_TRADE_PREVENTION));
            } else if (order.type() == OrderType.LIMIT) {
                book.add(order);
                listener.onEvent(new OrderRested(symbol, ts, orderId, order.side(), order.price(),
                        order.remainingQuantity()));
            } else {
                listener.onEvent(new OrderCancelled(symbol, ts, orderId, order.remainingQuantity(),
                        CancelReason.NO_LIQUIDITY));
            }
        }
        return orderId;
    }

    /**
     * Matches the incoming (taker) order against the best orders on the opposite side (makers).
     *
     * Loop:
     *   while the taker is not filled AND the opposite side is not empty AND the prices cross:
     *     - take the best opposite order (peekBest)
     *     - if the maker belongs to the same account, STOP (self-trade prevention): trades so far stand,
     *       submit cancels the taker's remainder, the maker is left untouched
     *     - matched quantity = the smaller of the two remainders
     *     - fill(quantity) on both
     *     - publish TradeExecuted. PRICE = THE MAKER'S PRICE (not the taker's!)
     *     - if the maker is filled, remove it from the book (pollBest)
     *
     * Note: a partially filled maker stays IN PLACE in the book and keeps its priority.
     *
     * @return true if it stopped because of a self-trade
     */
    private boolean match(Order taker, long ts) {
        Side opposite = taker.side().opposite();
        while (!taker.isFilled()
                && !book.isEmpty(opposite)
                && crosses(taker, book.bestPrice(opposite))) {
            Order maker = book.peekBest(opposite);
            if (maker.accountId() == taker.accountId()) {
                return true;
            }
            long qty = Math.min(taker.remainingQuantity(), maker.remainingQuantity());
            maker.fill(qty);
            taker.fill(qty);
            listener.onEvent(new TradeExecuted(symbol, ts, nextTradeId++,
                    maker.orderId(), taker.orderId(),
                    maker.accountId(), taker.accountId(),
                    taker.side(), maker.price(), qty));
            if (maker.isFilled()) {
                book.pollBest(opposite);
            }
        }
        return false;
    }

    /**
     * Can the taker match at this opposite-side price?
     *   MARKET     → always
     *   LIMIT BUY  → taker.price >= opposite price   (is the buyer willing to pay at least that much?)
     *   LIMIT SELL → taker.price <= opposite price   (is the seller willing to accept that little?)
     */
    private boolean crosses(Order taker, long oppositeBestPrice) {
        if (taker.type() == OrderType.MARKET) {
            return true;
        }
        return taker.side() == Side.BUY
                ? taker.price() >= oppositeBestPrice
                : taker.price() <= oppositeBestPrice;
    }

    /**
     * Cancels an order resting in the book.
     *   If it is in the book: remove it, OrderCancelled(remaining quantity, USER_REQUESTED)
     *   Otherwise (never existed, filled or already cancelled): CancelRejected(UNKNOWN_ORDER)
     */
    public void cancel(CancelCommand cmd) {
        long ts = cmd.timestamp();
        Order removed = book.remove(cmd.orderId());
        if (removed == null) {
            listener.onEvent(new CancelRejected(symbol, ts, cmd.orderId(), RejectReason.UNKNOWN_ORDER));
            return;
        }
        listener.onEvent(new OrderCancelled(symbol, ts, removed.orderId(), removed.remainingQuantity(),
                CancelReason.USER_REQUESTED));
    }
}
