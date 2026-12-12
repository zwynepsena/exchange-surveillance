package com.exchange.engine;

import com.exchange.engine.book.OrderBook;
import com.exchange.engine.book.TreeMapOrderBook;

class TreeMapMatchingEngineTest extends MatchingEngineContractTest {
    @Override
    protected OrderBook newBook() {
        return new TreeMapOrderBook();
    }
}
