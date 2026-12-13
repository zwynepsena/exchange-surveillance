package com.exchange.engine.support;

import com.exchange.engine.event.EngineEvent;
import com.exchange.engine.event.EventListener;

import java.util.ArrayList;
import java.util.List;

/** Collects the events the engine produces in tests, in order. */
public final class RecordingListener implements EventListener {

    private final List<EngineEvent> events = new ArrayList<>();

    @Override
    public void onEvent(EngineEvent event) {
        events.add(event);
    }

    public List<EngineEvent> all() {
        return List.copyOf(events);
    }

    /** Events of a given type, in order. E.g. ofType(TradeExecuted.class) */
    public <T extends EngineEvent> List<T> ofType(Class<T> type) {
        return events.stream().filter(type::isInstance).map(type::cast).toList();
    }

    /** Clears the events so far. For a clean start after "setup" steps. */
    public void clear() {
        events.clear();
    }
}
