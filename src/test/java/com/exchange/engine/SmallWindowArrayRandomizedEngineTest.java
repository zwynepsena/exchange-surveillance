package com.exchange.engine;

import com.exchange.engine.book.ArrayOrderBook;
import com.exchange.engine.book.OrderBook;

/** With a 4-slot window (max 16) the 90-110 price range of these tests also uses the grow and far paths. */
class SmallWindowArrayRandomizedEngineTest extends RandomizedEngineContractTest {
    @Override
    protected OrderBook newBook() {
        return new ArrayOrderBook(4, 16);
    }
}
