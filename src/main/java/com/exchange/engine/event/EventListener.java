package com.exchange.engine.event;

/** Motorun ürettiği olayları alan taraf. Testlerde olayları listeye toplar, ileride bir kuyruğa/dosyaya yazar. */
@FunctionalInterface
public interface EventListener {
    void onEvent(EngineEvent event);
}
