package com.exchange.engine.support;

import com.exchange.engine.event.EngineEvent;
import com.exchange.engine.event.EventListener;

import java.util.ArrayList;
import java.util.List;

/** Testlerde motorun ürettiği olayları sırasıyla toplar. */
public final class RecordingListener implements EventListener {

    private final List<EngineEvent> events = new ArrayList<>();

    @Override
    public void onEvent(EngineEvent event) {
        events.add(event);
    }

    public List<EngineEvent> all() {
        return List.copyOf(events);
    }

    /** Belirli türdeki olaylar, sırasıyla. Örn: ofType(TradeExecuted.class) */
    public <T extends EngineEvent> List<T> ofType(Class<T> type) {
        return events.stream().filter(type::isInstance).map(type::cast).toList();
    }

    /** O ana kadarki olayları siler. "Hazırlık" adımlarından sonra temiz başlamak için. */
    public void clear() {
        events.clear();
    }
}
