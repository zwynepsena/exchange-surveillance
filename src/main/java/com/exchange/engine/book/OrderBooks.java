package com.exchange.engine.book;

import java.util.Locale;
import java.util.function.Supplier;

/**
 * Chooses the OrderBook implementation by name: "array" (default, part D, faster) or "treemap" (the reference the
 * tests check the array book against).
 * Both produce identical events (OrderBookDifferentialTest), so the choice never changes the engine's output,
 * only its speed. EngineApp reads the name from the ORDER_BOOK environment variable.
 */
public final class OrderBooks {

    public static final String ENV_VAR = "ORDER_BOOK";
    public static final String DEFAULT = "array";

    private OrderBooks() {
    }

    /** null or blank → the default. Unknown names are refused (a typo must not silently pick a book). */
    public static Supplier<OrderBook> named(String name) {
        String n = name == null || name.isBlank() ? DEFAULT : name.trim().toLowerCase(Locale.ROOT);
        return switch (n) {
            case "treemap" -> TreeMapOrderBook::new;
            case "array" -> ArrayOrderBook::new;
            default -> throw new IllegalArgumentException(
                    ENV_VAR + "=" + name + " is not a book; use array (default) or treemap");
        };
    }

    /** The canonical name for a value of ORDER_BOOK (for the log). */
    public static String canonicalName(String name) {
        named(name);
        return name == null || name.isBlank() ? DEFAULT : name.trim().toLowerCase(Locale.ROOT);
    }
}
