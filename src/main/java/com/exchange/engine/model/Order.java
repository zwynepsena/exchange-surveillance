package com.exchange.engine.model;

/**
 * Motorun içindeki emir.
 *
 * Fiyat ve miktar long tutulur (Karar 2):
 *   - price    : tick cinsinden (ör. 1 tick = 0.01 TRY ise 100.000,00 TRY = 10_000_000)
 *   - quantity : en küçük birim cinsinden (ör. 1 = 1 satoshi)
 * MARKET emirlerde price = 0'dır ve kullanılmaz.
 *
 * Değişebilen tek alan remainingQuantity'dir. Gerisi emrin hayatı boyunca sabittir.
 */
public final class Order {

    private final long orderId;
    private final long accountId;
    private final Side side;
    private final OrderType type;
    private final long price;
    private final long originalQuantity;
    /** Motora giriş sırası. Aynı fiyatta önceliği bu belirler (zaman damgası değil!). */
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
     * Emrin bir kısmının (ya da tamamının) eşleştiğini kaydeder.
     * @throws IllegalArgumentException qty <= 0 ya da kalan miktardan büyükse
     */
    public void fill(long qty) {
        if (qty <= 0 || qty > remainingQuantity) {
            throw new IllegalArgumentException(
                    "Geçersiz dolum: qty=" + qty + ", kalan=" + remainingQuantity + ", orderId=" + orderId);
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
