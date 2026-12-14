package com.exchange.engine.book;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class OrderBooksTest {

    @Test
    @DisplayName("ORDER_BOOK: unset or blank → array (the default); array / treemap by name, case-insensitive")
    void namesAndDefault() {
        assertInstanceOf(ArrayOrderBook.class, OrderBooks.named(null).get());
        assertInstanceOf(ArrayOrderBook.class, OrderBooks.named("  ").get());
        assertInstanceOf(TreeMapOrderBook.class, OrderBooks.named("treemap").get());
        assertInstanceOf(ArrayOrderBook.class, OrderBooks.named("array").get());
        assertInstanceOf(ArrayOrderBook.class, OrderBooks.named(" ARRAY ").get());
        assertEquals("array", OrderBooks.canonicalName(null));
        assertEquals("treemap", OrderBooks.canonicalName("TreeMap"));
        assertEquals("array", OrderBooks.canonicalName("Array"));
    }

    @Test
    @DisplayName("An unknown name is refused, not silently replaced by the default")
    void unknownNameRefused() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> OrderBooks.named("arrray"));
        assertTrue(e.getMessage().contains("ORDER_BOOK=arrray"));
    }

    @Test
    @DisplayName("Every call gives a new, empty book (one per symbol)")
    void freshBookEachTime() {
        var books = OrderBooks.named("array");
        assertNotSame(books.get(), books.get());
    }
}
