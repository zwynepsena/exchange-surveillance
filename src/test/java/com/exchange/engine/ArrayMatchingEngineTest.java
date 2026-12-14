package com.exchange.engine;

import com.exchange.engine.book.ArrayOrderBook;
import com.exchange.engine.book.OrderBook;

class ArrayMatchingEngineTest extends MatchingEngineContractTest {
    @Override
    protected OrderBook newBook() {
        return new ArrayOrderBook();
    }
}
