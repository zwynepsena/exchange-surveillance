package com.exchange.engine;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.book.TreeMapOrderBook;

class TreeMapRandomizedEngineTest extends RandomizedEngineContractTest {
    @Override
    protected OrderBook newBook() {
        return new TreeMapOrderBook();
    }
}
