package com.exchange.engine.kafka;

import com.exchange.engine.MatchingEngine;
import com.exchange.engine.book.TreeMapOrderBook;
import com.exchange.engine.command.CancelCommand;
import com.exchange.engine.command.NewOrderCommand;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * "orders" topic'ini okuyup komutları motorlara veren döngü. TEK THREAD'de çalışır (PLAN, Karar 4):
 * motor thread-safe değil ve olmasına gerek yok.
 *
 * ÇOK SEMBOL (B2, SIMULATION.md §4): her sembolün kendi MatchingEngine'i ve defteri vardır; bir sembolün ilk
 * komutu geldiğinde oluşturulur. Her motor yalnızca kendi sembolünün komutlarını, geliş sırasıyla görür
 * (aynı sembolün komutları key = sembol sayesinde hep aynı partition'dadır), bu yüzden determinizm korunur.
 *
 * SEMBOL ↔ PARTITION: determinizm, bir sembolün bütün komutlarının TEK partition'dan, sırayla gelmesine dayanır
 * (üretici key = sembol kullanmalı). Döngü her sembolün ilk görüldüğü partition'ı hatırlar; aynı sembol başka
 * bir partition'da görünürse IllegalStateException ile DURUR (commit etmeden). İki partition arasındaki sıra
 * tanımsız olduğundan böyle bir akışı işlemeye devam etmek, replay'de farklı defter üretebilirdi.
 *
 * Her poll turunda sıra (PLAN, kritik nokta 3):
 *   1. Gelen bütün komutları sırayla motora ver
 *   2. publisher.flush()  → bu komutların olayları Kafka'ya YAZILDI
 *   3. offset commit       → ancak şimdi "bu komutlar işlendi" de
 * Çökme 2 ile 3 arasında olursa o turun komutları yeniden işlenir ve olayları tekrar yazılır
 * (at-least-once). Motor deterministik olduğu için tekrar yazılan olaylar BİREBİR aynıdır;
 * okuyan taraf (ör. tradeId ile) tekrarı ayıklayabilir.
 *
 * YENİDEN BAŞLATMA = BAŞTAN REPLAY (K3). prepare() "orders"ı en baştan okumaya ayarlar. Aşağıdaki kurallar
 * HER PARTITION İÇİN AYRI işler (bir partition replay'i bitirmişken diğeri sürüyor olabilir):
 *   - Daha önce commit edilmiş offset'ten önceki komutlar motora yine verilir (defter birebir yeniden kurulur)
 *     ama olayları YAYINLANMAZ: onlar zaten engine-events'te.
 *   - Commit edilmiş offset'e ulaşınca yayın normal devam eder.
 *   - Replay sürerken offset commit EDİLMEZ; yoksa commit edilmiş offset geriye gider ve
 *     replay ortasındaki bir çökmeden sonra eski olaylar tekrar yayınlanır.
 * Bu yüzden "orders" hiç silinmemeli (retention.ms=-1, docker-compose.yml).
 *
 * Bozuk mesajlar (okunamayan JSON, bilinmeyen tür, başka sembol) loglanır, ATLANIR ve offset'leri
 * commit edilir: tek bir bozuk mesaj borsayı durdurmamalı, yeniden başlayınca da aynı mesaja takılmamalı.
 * Geçersiz EMİRLER (ör. miktar 0) bozuk mesaj değildir: motora gider, OrderRejected üretir.
 * Motorun kendi hataları (bug) ise atlanmaz: döngü durur, offset commit edilmez. Defterin durumu
 * artık güvenilir değildir; yanlış defterle devam etmek durmaktan kötüdür.
 */
public final class KafkaCommandConsumer implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(KafkaCommandConsumer.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(200);

    private final Consumer<String, String> consumer;
    private final KafkaEventPublisher publisher;
    private final JsonCodec codec;
    private final Predicate<String> acceptsSymbol;

    /** sembol → motor. Yalnızca get/computeIfAbsent; üzerinde iterasyonla karar verilmez (determinizm). */
    private final Map<String, MatchingEngine> engines = new HashMap<>();

    /** sembol → komutlarının geldiği partition (ilk görüldüğü yer). */
    private final Map<String, Integer> symbolPartition = new HashMap<>();

    /** partition → bu offset'ten ÖNCEKİ komutlar replay (olay yayınlanmaz). Boşsa replay yok. */
    private final Map<TopicPartition, Long> replayUntil = new HashMap<>();

    private volatile boolean running = true;
    private long skipped;
    private long replayed;

    /** Bütün sembolleri işler. */
    public KafkaCommandConsumer(Consumer<String, String> consumer, KafkaEventPublisher publisher, JsonCodec codec) {
        this(consumer, publisher, codec, symbol -> true);
    }

    /**
     * YALNIZCA TESTLER İÇİN: acceptsSymbol dışındaki semboller atlanır ve offset'leri commit edilir. Aynı
     * consumer group'u paylaşan farklı filtreli süreçler birbirinin komutlarını kaybeder; bu yüzden üretimde
     * (EngineApp) kullanılmaz. Testlerde paylaşılan Kafka container'ında her testi kendi sembolüne ve kendi
     * group'una ayırmak için var.
     */
    KafkaCommandConsumer(Consumer<String, String> consumer, KafkaEventPublisher publisher, JsonCodec codec,
                                Predicate<String> acceptsSymbol) {
        this.consumer = consumer;
        this.publisher = publisher;
        this.codec = codec;
        this.acceptsSymbol = acceptsSymbol;
    }

    /** Sembolün motoru; o sembol için henüz komut gelmediyse null. */
    public MatchingEngine engine(String symbol) {
        return engines.get(symbol);
    }

    /** Motoru oluşturulmuş sembol sayısı. */
    public int symbolCount() {
        return engines.size();
    }

    /**
     * Açılış: "orders"ın bütün partition'larını atar, daha önce commit edilmiş offset'leri replay hedefi
     * olarak kaydeder ve en baştan okumaya ayarlar. Döngüden (run / pollOnce) önce BİR KEZ çağrılır.
     *
     * Grup üyeliği (subscribe) yerine doğrudan atama: bu sembollerin tek motoru biziz, rebalance istemiyoruz.
     * Offset commit'i yine group.id üzerinden çalışır.
     *
     * @return replay edilecek toplam komut sayısı (0 = motor ilk kez çalışıyor)
     */
    public long prepare() {
        List<TopicPartition> partitions = consumer.partitionsFor(Topics.ORDERS).stream()
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .toList();
        consumer.assign(partitions);

        long total = 0;
        Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(Set.copyOf(partitions));
        for (TopicPartition tp : partitions) {
            OffsetAndMetadata c = committed.get(tp);
            if (c != null && c.offset() > 0) {
                replayUntil.put(tp, c.offset());
                total += c.offset();
            }
        }
        consumer.seekToBeginning(partitions);
        if (total > 0) {
            log.info("Replay başlıyor: {} komut baştan işlenecek, olayları yayınlanmayacak ({})", total, replayUntil);
        }
        return total;
    }

    /** shutdown() çağrılana kadar çalışır. Önce prepare() çağrılmış olmalı. */
    @Override
    public void run() {
        try {
            while (running) {
                pollOnce(POLL_TIMEOUT);
            }
        } catch (WakeupException e) {
            if (running) {
                throw e;
            }
        }
    }

    /** Başka bir thread'den güvenle çağrılabilir: bekleyen poll'u uyandırır, döngü biter. */
    public void shutdown() {
        running = false;
        consumer.wakeup();
    }

    /** Tek bir poll turu. Testler döngüyü adım adım sürmek için bunu kullanır. Motora verilen komut sayısını döndürür. */
    public int pollOnce(Duration timeout) {
        ConsumerRecords<String, String> records = consumer.poll(timeout);
        if (records.isEmpty()) {
            return 0;
        }
        int processed = 0;
        for (ConsumerRecord<String, String> record : records) {
            boolean replaying = isReplay(record);
            publisher.setMuted(replaying);
            if (handle(record, replaying)) {
                processed++;
                if (replaying) {
                    replayed++;
                }
            }
        }
        publisher.setMuted(false);
        publisher.flush();
        commitPastReplay(records.partitions());
        return processed;
    }

    /** Hâlâ replay edilecek komut kaldı mı? */
    public boolean isReplaying() {
        for (var e : replayUntil.entrySet()) {
            if (consumer.position(e.getKey()) < e.getValue()) {
                return true;
            }
        }
        return false;
    }

    /** Atlanan (bozuk ya da başka sembole ait) mesaj sayısı. */
    public long skippedCount() {
        return skipped;
    }

    /** Replay sırasında motora yeniden verilen komut sayısı. */
    public long replayedCount() {
        return replayed;
    }

    private boolean isReplay(ConsumerRecord<String, String> record) {
        Long until = replayUntil.get(new TopicPartition(record.topic(), record.partition()));
        return until != null && record.offset() < until;
    }

    /** Yalnızca replay hedefini geçmiş partition'ların offset'ini commit eder (commit asla geriye gitmez). */
    private void commitPastReplay(Set<TopicPartition> partitions) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (TopicPartition tp : partitions) {
            long position = consumer.position(tp);
            Long until = replayUntil.get(tp);
            if (until == null || position >= until) {
                offsets.put(tp, new OffsetAndMetadata(position));
                if (until != null) {
                    replayUntil.remove(tp);
                    log.info("Replay bitti ({}): defter yeniden kuruldu, yayın devam ediyor", tp);
                }
            }
        }
        if (!offsets.isEmpty()) {
            consumer.commitSync(offsets);
        }
    }

    private boolean handle(ConsumerRecord<String, String> record, boolean replaying) {
        InboundCommand inbound;
        try {
            inbound = codec.decodeCommand(record.value());
        } catch (CommandFormatException e) {
            skip(record, e.getMessage(), replaying);
            return false;
        }
        if (!acceptsSymbol.test(inbound.symbol())) {
            skip(record, "Sembol bu sürecin filtresi dışında: " + inbound.symbol(), replaying);
            return false;
        }
        checkPartition(inbound.symbol(), record);
        MatchingEngine engine = engines.computeIfAbsent(inbound.symbol(),
                symbol -> new MatchingEngine(symbol, new TreeMapOrderBook(), publisher));
        switch (inbound.command()) {
            case NewOrderCommand c -> engine.submit(c);
            case CancelCommand c -> engine.cancel(c);
        }
        return true;
    }

    private void checkPartition(String symbol, ConsumerRecord<String, String> record) {
        Integer expected = symbolPartition.putIfAbsent(symbol, record.partition());
        if (expected != null && expected != record.partition()) {
            throw new IllegalStateException("Sembol " + symbol + " partition " + expected + "'de görülmüştü, şimdi "
                    + record.partition() + "'de (offset " + record.offset() + "). Üretici key = sembol kullanmalı;"
                    + " aksi hâlde sembolün komut sırası tanımsız olur.");
        }
    }

    private void skip(ConsumerRecord<String, String> record, String reason, boolean replaying) {
        skipped++;
        if (replaying) {
            log.debug("Mesaj atlandı (replay, partition={}, offset={}): {}", record.partition(), record.offset(), reason);
        } else {
            log.warn("Mesaj atlandı (partition={}, offset={}): {}", record.partition(), record.offset(), reason);
        }
    }
}
