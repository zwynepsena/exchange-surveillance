package com.exchange.engine;

import com.exchange.engine.book.ArrayOrderBook;
import com.exchange.engine.book.OrderBook;

class ArrayRandomizedEngineTest extends RandomizedEngineContractTest {
    @Override
    protected OrderBook newBook() {
        return new ArrayOrderBook();
    }
}
