package com.exchange.engine.model;

/**
 * An order inside the engine.
 *
 * Price and quantity are longs (decision 2):
 *   - price    : in ticks (e.g. if 1 tick = 0.01 TRY, then 100,000.00 TRY = 10_000_000)
 *   - quantity : in the smallest unit (e.g. 1 = 1 satoshi)
 * For MARKET orders price = 0 and is not used.
 *
 * remainingQuantity is the only mutable field. Everything else is fixed for the order's lifetime.
 */
public final class Order {

    private final long orderId;
    private final long accountId;
    private final Side side;
    private final OrderType type;
    private final long price;
    private final long originalQuantity;
    /** Arrival order in the engine. This decides priority at the same price (not the timestamp!). */
    private final long sequence;

    private long remainingQuantity;

    public Order(long orderId, long accountId, Side side, OrderType type,
                 long price, long quantity, long sequence) {
        this.orderId = orderId;
        this.accountId = accountId;
        this.side = side;
        this.type = type;
        this.price = price;
        this.originalQuantity = quantity;
        this.remainingQuantity = quantity;
        this.sequence = sequence;
    }

    /**
     * Records that part (or all) of the order was matched.
     * @throws IllegalArgumentException if qty <= 0 or larger than the remaining quantity
     */
    public void fill(long qty) {
        if (qty <= 0 || qty > remainingQuantity) {
            throw new IllegalArgumentException(
                    "Invalid fill: qty=" + qty + ", remaining=" + remainingQuantity + ", orderId=" + orderId);
        }
        remainingQuantity -= qty;
    }

    public boolean isFilled() {
        return remainingQuantity == 0;
    }

    public long orderId()           { return orderId; }
    public long accountId()         { return accountId; }
    public Side side()              { return side; }
    public OrderType type()         { return type; }
    public long price()             { return price; }
    public long originalQuantity()  { return originalQuantity; }
    public long remainingQuantity() { return remainingQuantity; }
    public long sequence()          { return sequence; }

    @Override
    public String toString() {
        return "Order{id=" + orderId + ", acc=" + accountId + ", " + side + " " + type
                + ", price=" + price + ", qty=" + remainingQuantity + "/" + originalQuantity
                + ", seq=" + sequence + "}";
    }
}
