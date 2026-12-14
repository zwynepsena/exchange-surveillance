# Eşleştirme Motoru + Kafka + Piyasa Gözetimi — Proje Planı (v2)

> **Hedef:** Midas New Grad başvurusu. Proje iki şeyi birlikte göstermeli:
> 1. **Mühendislik:** Java ile doğru ve sağlam bir eşleştirme motoru, Kafka ile olay tabanlı (event-driven) mimari. Bunlar Midas ilanlarında açıkça isteniyor.
> 2. **Data science:** Motorun ürettiği veriden manipülasyonu yakalayan, sonucunu ölçen ve açıklayan bir ML modülü.

## Mimari

```
 ┌──────────────── Python ────────────────┐
 │  Simülasyon trader'ları                 │
 │  (normal + manipülatör, etiketli)       │
 └───────────────┬────────────────────────┘
                 │ emir komutları (JSON)
                 ▼
        ┌──────────────────┐
        │ Kafka: "orders"  │  ← kalıcı, sıralı komut kaydı (= journal)
        └────────┬─────────┘
                 ▼
 ┌──────────────── Java ──────────────────┐
 │  KafkaCommandConsumer (tek thread)      │
 │        → MatchingEngine → OrderBook     │
 │        → KafkaEventPublisher            │
 └───────────────┬────────────────────────┘
                 ▼
        ┌──────────────────────────┐
        │ Kafka: "engine-events"   │  ← trade, emir, iptal olayları
        └────────┬─────────────────┘
                 ▼
 ┌──────────────── Python ────────────────┐
 │  Gözetim: özellikler → kurallar + ML    │
 │  → alarm + açıklama → Streamlit panel   │
 └────────────────────────────────────────┘
```

**Neden bu mimari güzel?**
- Motor Kafka'yı bilmiyor. `EventListener` arayüzü sayesinde testlerde listeye, canlıda Kafka'ya yazıyor. Çekirdek temiz kalıyor.
- `orders` topic'i aynı zamanda **journal** görevi görüyor. Motor çökerse son işlediği offset'ten devam eder ya da baştan okuyup defteri yeniden kurar (replay). Bu, sektörde **event sourcing** denen yaklaşım. Kendi journal dosyamızı yazmamıza gerek kalmıyor.
- Python tarafı motordan tamamen bağımsız. İstediği kadar tüketici (consumer) ekleyebilir.

---

## Verilen kararlar

| # | Konu | Karar |
|---|---|---|
| 1 | Dil / build | Java 21 + Maven (motor), Python (simülasyon + data science) |
| 2 | Fiyat ve miktar | `long` (tick / en küçük birim) |
| 3 | Order book | Önce `TreeMapOrderBook`. Dizi tabanlı `ArrayOrderBook` **zaman kalırsa** (bkz. Bölüm D) |
| 4 | Eşzamanlılık | Her sembol için tek thread |
| 5 | Mesajlaşma | **Kafka** (Midas da kullanıyor). Yerelde Docker ile tek broker, KRaft modu |
| 6 | Journal / replay | Kafka `orders` topic'i + periyodik snapshot |
| 7 | Odak | Motor sağlam ama sade; **asıl derinlik data science tarafında** |
| 8 | Self-trade | Gelen emir aynı hesabın bekleyen emrine denk gelince durur: o ana kadarki işlemler geçerli, kalanı `SELF_TRADE_PREVENTION` ile iptal edilir, bekleyen emre dokunulmaz. Wash trading bu yüzden en az iki hesapla yapılmak zorunda (B4 graf özellikleri için önemli) |
| 9 | Zaman | Komutla dışarıdan gelir (epoch ms). Her olay, onu doğuran komutun zamanını taşır. Öncelik timestamp ile değil `sequence` ile belirlenir |
| 10 | Mesaj formatı | **JSON.** Kurallar: (1) fiyat ve miktar JSON’da da tam sayı (`10000000`, `10000000.0` değil; Python’da float’a çevrilmez), (2) her mesajda `"type"` alanı (`"TradeExecuted"` vb.), (3) her mesajda `"v": 1` (format sürümü), (4) Kafka key = sembol. Emir türü çakışmasın diye `OrderType` JSON’da `"orderType"` adıyla yazılır |
| 11 | Partition | Şimdilik topic başına 1 partition (tek sembol). Key zaten sembol olduğu için çok sembole geçince partition sayısı artırılabilir |
| 12 | Yeniden başlatma | Snapshot yok: motor her açılışta `orders`'ı baştan replay eder (deterministik → defter birebir döner). Bu yüzden `orders` hiç silinmez (`retention.ms=-1`). Bozuk (okunamayan) mesaj loglanıp atlanır ve offset'i commit edilir. Geçersiz emir (miktar 0 vb.) bozuk sayılmaz: motora gidip `OrderRejected` üretir. Dead-letter topic B2'de gerekirse eklenir |
| 13 | `clientOrderId` | Her `NewOrder` komutunda **zorunlu** (boş olmayan metin, en fazla 64 karakter). `OrderAccepted` ve `OrderRejected` olayları da taşır; Python (B3) simülasyon etiketlerini motorun olaylarıyla bununla birleştirir. **Tekrar kontrolü hesap bazında, tüm zamanlar için:** aynı hesap + aynı id ikinci kez gelirse `DUPLICATE_CLIENT_ORDER_ID` ile reddedilir (ilk emir dolmuş ya da iptal edilmiş olsa da). **Id'yi yalnızca kabul edilen emir harcar:** geçersiz diye reddedilen emrin id'si düzeltilmiş emirde yeniden kullanılabilir. Böylece garanti şu: her (hesap, clientOrderId) için **en fazla bir `OrderAccepted`**. Kontrol sırası: miktar → fiyat → tekrar. Görülmüş id kümesi kaydedilmez, replay ile yeniden kurulur; üzerinde iterasyon yapılmaz (determinizm) |

## Hâlâ açık olan kararlar
- (şu an açık karar yok)

---

## Bölüm A — Java motoru çekirdeği (~1,5 hafta) ✅ TAMAMLANDI

### A1 — Çekirdek ✅
- [x] `TreeMapOrderBook`
- [x] `MatchingEngine`: limit, piyasa, iptal, kısmi eşleşme, fiyat-zaman önceliği
- [x] 42 test yeşil

### A2 — Olaylara zaman ve sembol bilgisi ✅
- [x] Olaylara `timestamp` ekle. Dikkat: motorun **içinde** sistem saati okunmaz. Zaman, komutla birlikte dışarıdan gelir. Yoksa replay farklı sonuç verir (determinizm).
- [x] Olaylara `symbol` ekle (motor sembolü constructor’dan alır)
- [x] Self-trade önleme (+3 test; zaman/sembol için +2 test → toplam 47)

---

## Bölüm K — Kafka entegrasyonu (~1-1,5 hafta) ✅ TAMAMLANDI

### K1 — Altyapı ✅
- [x] `docker-compose.yml`: tek Kafka broker (KRaft modu, Zookeeper’sız) + Kafka UI (topic’leri tarayıcıdan görmek için)
- [x] Topic’ler: `orders`, `engine-events` (ikisi de `retention.ms=-1`: journal hiç silinmez)

### K2 — Java tarafı ✅
- [x] JSON ↔ komut/olay dönüşümü (Jackson): `JsonCodec`. Tam sayı olmayan fiyat/miktar reddedilir
- [x] `KafkaEventPublisher implements EventListener`: olayları `engine-events`'e yazar (key = sembol)
- [x] `KafkaCommandConsumer`: `orders`'tan okur, tek thread'de motora verir. Bozuk ya da başka sembole ait mesaj loglanıp atlanır
- [x] Offset yönetimi: komutlar işlenir → olaylar `flush` edilir → **ancak sonra** offset commit edilir. Olay yazılamazsa commit edilmez
- [x] Testcontainers ile gerçek Kafka'ya karşı entegrasyon testi (`KafkaPipelineIT`, `mvn verify`)
- [x] `EngineApp` (`mvn -q compile exec:exec`). K2'de daha önce çalışmışsa başlamayı reddediyordu; K3'te yerini replay aldı

### K3 — Dayanıklılık ✅
- [x] ~~Snapshot~~ → yerine **baştan replay** (Karar 12). Snapshot yalnızca bir hızlandırma; Bölüm D'ye taşındı
- [x] Açılışta `orders` en baştan okunur. Commit edilmiş offset'e kadar olaylar yayınlanmaz; replay bitene kadar offset commit edilmez (geriye gitmesin)
- [x] **Çökme testi** (`KafkaCrashRecoveryIT`): 600 rastgele komut, rastgele anda ölüm, iki tür: commit'ten sonra ve flush ile commit arasında. Defter birebir aynı. Olaylar ya birebir aynı ya da yalnızca commit edilemeyen turun olayları birebir tekrar. Kod bilerek bozularak testin hatayı yakaladığı doğrulandı
- [x] **Idempotency:** `clientOrderId` (Karar 13). Aynı komut iki kez gelirse (Python tarafı yeniden denerse) ikincisi `DUPLICATE_CLIENT_ORDER_ID` ile reddedilir; yeniden başlatmadan sonra da. Testler: motor (6), Kafka replay (1), rastgele testte %5 tekrar gönderim, çökme testinde %5 tekrar gönderim. Kod bilerek bozularak testlerin yakaladığı doğrulandı
- Mülakat konusu: "exactly-once" ne demek? Bizde defterin durumu, replay sayesinde her komutu tam bir kez yansıtır. Olaylar ise at-least-once yayınlanır, ama tekrarlar birebir aynıdır (deterministik motor) ve okuyan taraf onları ayıklayabilir

---

## Bölüm B — Data Science: piyasa gözetimi (~4-5 hafta) ⭐

### B1 — Alanı öğrenme (2-3 gün) ✅
- [x] Wash trading, spoofing, layering, pump & dump: tanımlar ve verideki izleri
- [x] Kısa bir not yaz, README'nin bir bölümü olacak → [`docs/B1-MANIPULATION.md`](B1-MANIPULATION.md)

### B2 — Simülasyon (1-1,5 hafta) ✅
- [x] Python Kafka producer ile `orders`'a emir gönderen trader'lar
- [x] Normal trader'lar: piyasa yapıcı, gürültü trader'ı, momentum trader'ı, büyük yatırımcı
- [x] Manipülatörler: wash trading halkası, spoofer (pump & dump yapılmadı)
- [x] Gerçek etiketler (ground truth) ayrı bir dosyaya kaydedilir, Kafka'ya **gitmez**
- [x] Seed ile tekrarlanabilir senaryolar; eğitim, doğrulama ve test için ayrı "günler"

### B3 — Veri hazırlama + keşifsel analiz (EDA) (1 hafta) ✅
- [x] Python consumer: `engine-events`'i okuyup Parquet dosyalarına yazar
- [x] EDA notebook'u: manipülatörlerle normal trader'ların davranış farkı (grafiklerle) → `reports/b3-eda/`
- [x] Özellikler (hesap × zaman penceresi): iptal oranı, emrin defterde kalma süresi, emir büyüklüğü oranı, karşı taraf yoğunluğu, net pozisyon / hacim oranı, işlemden önce ve sonra fiyat hareketi
- [x] Kural tabanlı baseline

### B4 — Modelleme (1-1,5 hafta) ✅
- [x] LightGBM (denetimli) ve Isolation Forest (denetimsiz) karşılaştırması
- [x] (Opsiyonel, kısmen: pair dependence) Graf özellikleri: hesaplar düğüm, işlemler kenar. Wash trading halkalarını yakalamak için.
- [x] Değerlendirme: PR-AUC, manipülasyon türüne göre recall, "günde kaç alarm çıkıyor"
- [x] Hata analizi: özellikle yanlışlıkla işaretlenen piyasa yapıcılar
- [x] **Genelleme testi:** eğitimde hiç görülmemiş manipülatör parametreleriyle test

### B5 — Gerçek zamanlı tespit + açıklama + panel (1 hafta) ✅
- [x] Eğitilmiş modelin canlı akışta çalışması: consumer pencereyi kapatınca modeli çalıştırır, alarmı `alerts` topic'ine yazar
- [x] SHAP + insanın okuyabileceği gerekçe ("Bu hesap 5 dakikada 40 emir koyup %95'ini iptal etti…")
- [x] Streamlit paneli: canlı fiyat, alarmlar, açıklamalar

---

## Bölüm D — Zaman kalırsa (performans)
- [ ] Snapshot: replay süresi uzarsa defterin durumu ve son offset periyodik olarak yazılır, açılışta oradan devam edilir
- [x] `ArrayOrderBook` (dizi tabanlı) + aynı sözleşme testleri + diferansiyel test; `ORDER_BOOK` ile seçilir, varsayılan TreeMap
- [x] JMH benchmark: iki defterin karşılaştırması, p50/p99 (`reports/d/BENCHMARK.md`)
- [ ] LMAX Disruptor

> Bu bölüm CV'yi güçlendirir ama başvuru için şart değil. Önce A → K → B bitsin.

---

## Kritik noktalar

**Motor**
1. Defter asla çaprazlanmaz. Miktar korunur. İşlem fiyatı her zaman maker'ın fiyatıdır.
2. Motorun içinde saat, rastgelelik ya da `HashMap` sırasına bağlı mantık olmaz (determinizm → replay).

**Kafka**
3. Offset, komut işlendikten **sonra** commit edilir. Önce commit edilirse çökmede komut kaybolur.
4. Aynı komut iki kez gelebilir (at-least-once). Idempotency için `clientOrderId` kullanılır.
5. Tek sembolün bütün komutları **aynı partition'a** gitmeli, yoksa sıra bozulur.

**Data science**
6. Model simülasyon kodunu ezberlememeli: parametreler rastgele olmalı, masum ama benzer davranan hesaplar bulunmalı, testte görülmemiş varyantlar olmalı.
7. Veri sızıntısı (leakage) olmamalı: veri senaryoya veya zamana göre ayrılmalı.
8. Accuracy kullanılmaz; PR-AUC, recall ve alarm yükü kullanılır.

---

## Takvim (haftada ~8-10 saat)

| Bölüm | Süre | Kümülatif |
|---|---|---|
| A1-A2 | ~1,5 hafta | 1,5 |
| K1-K3 | ~1,5 hafta | 3 |
| B1-B3 | ~2,5 hafta | 5,5 |
| B4-B5 | ~2 hafta | 7,5 |
| D (opsiyonel) | ~1,5 hafta | 9 |

**Ara hedefler:**
- **~3. hafta:** Kafka'lı, çökmeye dayanıklı motor. İlan erken açılırsa bununla başvurabilirsin.
- **~5,5. hafta:** + simülasyon ve EDA. Data science tarafı görünür hale gelir.
- **~7,5. hafta:** Tam proje.

---

## Mülakatta gelebilecek sorular
- Motor neden tek thread? Kafka partition'ları ile ilişkisi ne?
- Motor çökerse ne olur? Offset'i ne zaman commit ediyorsun, neden?
- Aynı emir iki kez gelirse ne olur?
- Spoofing nedir, verinde nasıl görünüyor?
- Veriyi neden simülasyonla ürettin? Model gerçekte işe yarar mı?
- Neden accuracy değil de PR-AUC? Eşiği nasıl seçtin?
- Piyasa yapıcıları manipülatörlerden nasıl ayırdın?
