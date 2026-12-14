package com.exchange.engine.book;

import com.exchange.engine.model.Order;
import com.exchange.engine.model.Side;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.TreeMap;

/**
 * Fast order book (part D). Same behaviour as {@link TreeMapOrderBook}, checked by the same contract tests and by a
 * differential test that runs one seeded command stream through both books and compares every event.
 *
 * Data structure, per side:
 *   window   : Level[] indexed by (price - base); one slot per tick. A price inside the window is an array index,
 *              no tree search and no boxing.
 *   occupied : bitset of the non-empty slots. The next best level after the best one empties is found a 64-slot
 *              word at a time (Long.numberOfTrailingZeros / numberOfLeadingZeros), not slot by slot.
 *   best     : index of the best non-empty slot (highest bid / lowest ask), -1 if the window is empty.
 *   far      : levels whose price is outside the window (normally empty). See "prices outside the window".
 * Each level is a doubly linked list of nodes in FIFO order, so cancelling an order in the middle of a level is O(1).
 * Shared: ids, a long → node open-addressing map (no Long boxing), for get / remove.
 *
 * Prices outside the window are never rejected:
 *   - if the side's window holds no level, it is re-centred on the new price (the market moved);
 *   - otherwise, if the window can grow to cover the new price within maxLevels slots, it grows: a new array, the
 *     non-empty levels copied over (O(levels), rare);
 *   - otherwise (a price absurdly far from the rest, e.g. 1 tick next to 10^12) the level goes to `far`, a TreeMap
 *     like the reference book's. bestPrice compares the window's best with far's best, so the order of levels is
 *     always exactly the reference book's.
 * Levels in `far` that a re-centred or grown window now covers are moved into it.
 *
 * Not thread-safe (one engine thread per symbol, decision 4). Deterministic: nothing depends on hash iteration order.
 */
public final class ArrayOrderBook implements OrderBook {

    public static final int DEFAULT_INITIAL_LEVELS = 1024;
    public static final int DEFAULT_MAX_LEVELS = 1 << 20;

    private final int initialLevels;
    private final int maxLevels;
    private final SideBook bids;
    private final SideBook asks;
    private final NodeIndex ids = new NodeIndex();
    private Node freeNodes;                    // recycled nodes (a resting order costs no allocation once warmed up)

    public ArrayOrderBook() {
        this(DEFAULT_INITIAL_LEVELS, DEFAULT_MAX_LEVELS);
    }

    /** Small values exercise the growing / re-centring / far paths in tests. */
    public ArrayOrderBook(int initialLevels, int maxLevels) {
        if (initialLevels < 1 || maxLevels < initialLevels) {
            throw new IllegalArgumentException("need 1 <= initialLevels <= maxLevels");
        }
        this.initialLevels = initialLevels;
        this.maxLevels = maxLevels;
        this.bids = new SideBook(true);
        this.asks = new SideBook(false);
    }

    // ------------------------------------------------------------------ nodes and levels

    private static final class Node {
        Order order;
        Node prev, next;
        Level level;
    }

    private static final class Level {
        final long price;
        Node head, tail;
        int count;

        Level(long price) {
            this.price = price;
        }

        void append(Node n) {
            n.level = this;
            n.prev = tail;
            n.next = null;
            if (tail == null) head = n; else tail.next = n;
            tail = n;
            count++;
        }

        void unlink(Node n) {
            if (n.prev == null) head = n.next; else n.prev.next = n.next;
            if (n.next == null) tail = n.prev; else n.next.prev = n.prev;
            count--;
        }
    }

    private Node newNode(Order order) {
        Node n = freeNodes;
        if (n == null) {
            n = new Node();
        } else {
            freeNodes = n.next;
        }
        n.order = order;
        return n;
    }

    private void recycle(Node n) {
        n.order = null;
        n.level = null;
        n.prev = null;
        n.next = freeNodes;
        freeNodes = n;
    }

    private SideBook side(Side side) {
        return side == Side.BUY ? bids : asks;
    }

    // ------------------------------------------------------------------ OrderBook

    @Override
    public void add(Order order) {
        if (ids.get(order.orderId()) != null) {
            throw new IllegalStateException("Order already in the book: orderId=" + order.orderId());
        }
        Node n = newNode(order);
        side(order.side()).levelForAdd(order.price()).append(n);
        ids.put(order.orderId(), n);
    }

    @Override
    public long bestPrice(Side side) {
        Level l = side(side).bestLevel();
        return l == null ? NO_PRICE : l.price;
    }

    @Override
    public Order peekBest(Side side) {
        Level l = side(side).bestLevel();
        return l == null ? null : l.head.order;
    }

    @Override
    public Order pollBest(Side side) {
        SideBook s = side(side);
        Level l = s.bestLevel();
        if (l == null) {
            return null;
        }
        Node n = l.head;
        Order order = n.order;
        l.unlink(n);
        if (l.count == 0) {
            s.levelEmptied(l);
        }
        ids.remove(order.orderId());
        recycle(n);
        return order;
    }

    @Override
    public Order remove(long orderId) {
        Node n = ids.remove(orderId);
        if (n == null) {
            return null;
        }
        Order order = n.order;
        Level l = n.level;
        l.unlink(n);
        if (l.count == 0) {
            side(order.side()).levelEmptied(l);
        }
        recycle(n);
        return order;
    }

    @Override
    public Order get(long orderId) {
        Node n = ids.get(orderId);
        return n == null ? null : n.order;
    }

    @Override
    public long quantityAt(Side side, long price) {
        Level l = side(side).find(price);
        long total = 0;
        for (Node n = l == null ? null : l.head; n != null; n = n.next) {
            total += n.order.remainingQuantity();
        }
        return total;
    }

    @Override
    public List<Long> priceLevels(Side side) {
        return side(side).priceLevels();
    }

    @Override
    public List<Order> ordersAt(Side side, long price) {
        Level l = side(side).find(price);
        if (l == null) {
            return List.of();
        }
        List<Order> out = new ArrayList<>(l.count);
        for (Node n = l.head; n != null; n = n.next) {
            out.add(n.order);
        }
        return out;
    }

    @Override
    public int orderCount() {
        return ids.size();
    }

    // ------------------------------------------------------------------ one side

    private final class SideBook {
        final boolean isBid;
        Level[] slots;           // null until the first order
        long[] occupied;
        long base;               // price of slots[0]; always >= 0 and base + slots.length - 1 <= Long.MAX_VALUE
        int best = -1;           // best non-empty slot, -1 if none
        int windowLevels;        // non-empty slots
        TreeMap<Long, Level> far; // best first; null until needed

        SideBook(boolean isBid) {
            this.isBid = isBid;
        }

        /** Is the price inside the window? (No overflow: base >= 0 and price > 0.) */
        private int indexOf(long price) {
            if (slots == null) return -1;
            long off = price - base;
            return off >= 0 && off < slots.length ? (int) off : -1;
        }

        Level bestLevel() {
            Level w = best < 0 ? null : slots[best];
            if (far == null || far.isEmpty()) return w;
            Level f = far.firstEntry().getValue();
            if (w == null) return f;
            return better(f.price, w.price) ? f : w;
        }

        private boolean better(long a, long b) {
            return isBid ? a > b : a < b;
        }

        Level find(long price) {
            int i = indexOf(price);
            if (i >= 0) {
                Level l = slots[i];
                return l != null && l.count > 0 ? l : null;
            }
            return far == null ? null : far.get(price);
        }

        Level levelForAdd(long price) {
            int i = indexOf(price);
            if (i < 0) {
                if (slots == null || windowLevels == 0) {
                    recentre(price, slots == null ? initialLevels : slots.length);
                    i = indexOf(price);
                } else if (Math.max(price, top()) - Math.min(price, base) < maxLevels) {
                    grow(price);
                    i = indexOf(price);
                } else {
                    return farLevel(price);
                }
            }
            Level l = slots[i];
            if (l == null) {
                l = new Level(price);
                slots[i] = l;
            }
            if (l.count == 0) {
                markOccupied(i);
            }
            return l;
        }

        private long top() {
            return base + slots.length - 1;
        }

        private Level farLevel(long price) {
            if (far == null) {
                far = new TreeMap<>(isBid ? Comparator.<Long>reverseOrder() : Comparator.<Long>naturalOrder());
            }
            return far.computeIfAbsent(price, Level::new);
        }

        private void markOccupied(int i) {
            occupied[i >>> 6] |= 1L << i;
            windowLevels++;
            if (best < 0 || (isBid ? i > best : i < best)) best = i;
        }

        void levelEmptied(Level l) {
            int i = indexOf(l.price);
            if (i >= 0 && slots[i] == l) {
                occupied[i >>> 6] &= ~(1L << i);
                windowLevels--;
                if (i == best) {
                    best = windowLevels == 0 ? -1 : (isBid ? prevSet(i) : nextSet(i));
                }
            } else {
                far.remove(l.price);
            }
        }

        private int nextSet(int from) {
            int w = from >>> 6;
            long bits = occupied[w] & (-1L << from);
            while (bits == 0) {
                if (++w == occupied.length) return -1;
                bits = occupied[w];
            }
            return (w << 6) + Long.numberOfTrailingZeros(bits);
        }

        private int prevSet(int from) {
            int w = from >>> 6;
            long bits = occupied[w] & (-1L >>> (63 - (from & 63)));
            while (bits == 0) {
                if (--w < 0) return -1;
                bits = occupied[w];
            }
            return (w << 6) + 63 - Long.numberOfLeadingZeros(bits);
        }

        /** A base for a window of `cap` slots starting near `wanted`, kept inside [0, Long.MAX_VALUE - cap + 1]. */
        private long clampBase(long wanted, int cap) {
            return Math.min(Math.max(0, wanted), Long.MAX_VALUE - cap + 1);
        }

        /** The window holds no level: put it around the price (keeping its size) and pull in covered far levels. */
        private void recentre(long price, int cap) {
            slots = new Level[cap];
            occupied = new long[(cap + 63) >>> 6];
            base = clampBase(price - cap / 2, cap);
            best = -1;
            windowLevels = 0;
            pullInFarLevels();
        }

        /** Grows the window to cover the price; the non-empty levels keep their price, so only their index moves. */
        private void grow(long price) {
            long lo = Math.min(price, base), hi = Math.max(price, top());
            long needed = hi - lo + 1;                                   // <= maxLevels (checked by the caller)
            int cap = (int) Math.min(maxLevels, Math.max(needed + needed / 2, 2L * slots.length));
            long newBase = clampBase(lo - (cap - needed) / 2, cap);
            Level[] oldSlots = slots;
            long[] oldOccupied = occupied;
            slots = new Level[cap];
            occupied = new long[(cap + 63) >>> 6];
            base = newBase;
            best = -1;
            windowLevels = 0;
            for (int w = 0; w < oldOccupied.length; w++) {
                for (long bits = oldOccupied[w]; bits != 0; bits &= bits - 1) {
                    Level l = oldSlots[(w << 6) + Long.numberOfTrailingZeros(bits)];
                    int i = (int) (l.price - base);
                    slots[i] = l;
                    markOccupied(i);
                }
            }
            pullInFarLevels();
        }

        private void pullInFarLevels() {
            if (far == null || far.isEmpty()) return;
            var it = far.values().iterator();
            while (it.hasNext()) {
                Level l = it.next();
                int i = indexOf(l.price);
                if (i >= 0) {
                    slots[i] = l;
                    markOccupied(i);
                    it.remove();
                }
            }
        }

        List<Long> priceLevels() {
            List<Long> out = new ArrayList<>(windowLevels + (far == null ? 0 : far.size()));
            if (slots != null) {
                for (int w = 0; w < occupied.length; w++) {
                    for (long bits = occupied[w]; bits != 0; bits &= bits - 1) {
                        out.add(base + (w << 6) + Long.numberOfTrailingZeros(bits));
                    }
                }
            }
            if (far != null) out.addAll(far.keySet());
            out.sort(isBid ? Comparator.reverseOrder() : Comparator.naturalOrder());
            return out;
        }
    }

    // ------------------------------------------------------------------ orderId → node

    /**
     * Open addressing with linear probing over long keys (no boxing). Fibonacci hashing spreads the engine's
     * sequential orderIds. Deletion shifts the following entries back, so there are no tombstones.
     */
    private static final class NodeIndex {
        private long[] keys = new long[1024];
        private Node[] vals = new Node[1024];
        private int shift = 64 - 10;
        private int size;

        int size() {
            return size;
        }

        private int slot(long key) {
            return (int) ((key * 0x9E3779B97F4A7C15L) >>> shift);
        }

        Node get(long key) {
            int mask = vals.length - 1;
            for (int i = slot(key); vals[i] != null; i = (i + 1) & mask) {
                if (keys[i] == key) return vals[i];
            }
            return null;
        }

        void put(long key, Node value) {
            if (size * 2 >= vals.length) resize();
            int mask = vals.length - 1;
            int i = slot(key);
            while (vals[i] != null) {
                if (keys[i] == key) {
                    vals[i] = value;
                    return;
                }
                i = (i + 1) & mask;
            }
            keys[i] = key;
            vals[i] = value;
            size++;
        }

        Node remove(long key) {
            int mask = vals.length - 1;
            int i = slot(key);
            while (vals[i] != null && keys[i] != key) i = (i + 1) & mask;
            Node removed = vals[i];
            if (removed == null) return null;
            // backward-shift deletion: move later entries of the probe run into the hole when allowed
            int hole = i;
            for (int j = (hole + 1) & mask; vals[j] != null; j = (j + 1) & mask) {
                int home = slot(keys[j]);
                boolean stays = hole <= j ? (hole < home && home <= j) : (hole < home || home <= j);
                if (!stays) {
                    keys[hole] = keys[j];
                    vals[hole] = vals[j];
                    hole = j;
                }
            }
            vals[hole] = null;
            size--;
            return removed;
        }

        private void resize() {
            long[] oldKeys = keys;
            Node[] oldVals = vals;
            keys = new long[oldKeys.length * 2];
            vals = new Node[oldVals.length * 2];
            shift--;
            size = 0;
            for (int i = 0; i < oldVals.length; i++) {
                if (oldVals[i] != null) put(oldKeys[i], oldVals[i]);
            }
        }
    }

    /** For tests: the window's current size on a side (0 before the first order). */
    int windowSize(Side side) {
        SideBook s = side(side);
        return s.slots == null ? 0 : s.slots.length;
    }

    /** For tests: number of levels outside the window on a side. */
    int farLevels(Side side) {
        SideBook s = side(side);
        return s.far == null ? 0 : s.far.size();
    }

    @Override
    public String toString() {
        return "ArrayOrderBook{orders=" + ids.size() + ", bidWindow=" + windowSize(Side.BUY)
                + ", askWindow=" + windowSize(Side.SELL) + ", far=" + (farLevels(Side.BUY) + farLevels(Side.SELL))
                + ", initial=" + initialLevels + ", max=" + maxLevels + "}";
    }
}
