# B2 — Etiketli piyasa simülasyonu: tasarım

Durum: **onaylandı** (kararlar §8'de). Önceki taslaktaki **[öneri]** ve **[karar gerekli]** işaretleri kaldırıldı; verilen kararlar ilgili bölümlere işlendi.

---

## 1. Genel akış

```
  config.yaml (gün başına, seed'li)
        │
        ▼
 ┌──────────── sim (Python) ────────────┐        orders (key = SIM-D001)
 │ tick t:                              │ ─────────────────────────────────►  Java motoru
 │  1. referans fiyat adımı (random walk)│                                     (her sembole ayrı defter)
 │  2. her trader karar verir           │ ◄─────────────────────────────────
 │  3. komutları seed'li sırayla gönder │        engine-events
 │  4. tüm sonuçları bekle (lockstep)   │
 │  5. defter görünümünü güncelle       │
 └──────────────┬───────────────────────┘
                ▼
   labels/: accounts, episodes, orders_labels (Parquet)  ── Kafka'ya GİTMEZ
```

### Lockstep: aynı seed = aynı veri

Her tick'te simülasyon şu adımları izler:

1. Komutları gönderir. Trader'ların tick içindeki sırası **her tick'te seed'li olarak karıştırılır.** Sabit bir sıra (örneğin hep önce piyasa yapıcılar) motorun verdiği `sequence` numaralarına yansır ve model trader türünü sıradan ezberleyebilirdi. Karıştırma seed'li olduğu için determinizm bozulmaz.
2. Komutların sonuçları gelene kadar bekler:
   - Her `NewOrder` için `clientOrderId`'si eşleşen bir `OrderAccepted` ya da `OrderRejected`.
   - Her `Cancel` için `orderId`'si eşleşen bir `OrderCancelled(USER_REQUESTED)` ya da `CancelRejected`. İptal komutlarında `clientOrderId` yok; ama iptal edilen emrin `orderId`'si, o emir kabul edildiğinde zaten öğrenilmiş oluyor.
3. Ancak bundan sonra bir sonraki tick'e geçer.

Motor deterministik ve sembolün bütün komutları tek bir partition'dan geçiyor. Trader'ların kararları da yalnızca önceki tick'lerin sonuçlarına ve seed'li rastgele sayılara bağlı. Bu yüzden aynı `config.yaml` her çalıştırmada **birebir aynı** komutları ve olayları üretir. Bunu bir test doğrulayacak (§7).

### Trader'ların piyasayı görmesi

Simülasyon `engine-events`'i okuyup her sembol için bir **defter görünümü** tutar:
- `OrderRested` ekler,
- `TradeExecuted` maker'ın miktarını düşürür,
- `USER_REQUESTED` sebepli `OrderCancelled` siler.

Trader'lar en iyi fiyatları, derinliği, son işlem fiyatını ve kendi açık emirlerini bu görünümden okur. Bu kod ayrı bir modüldür (`sim/book_view.py`). B3'te özellik çıkarımı aynı modülü kullanır, böylece "emir verildiği andaki defter" iki tarafta da aynı şekilde hesaplanır.

**Şart:** B3'teki özellikler **yalnızca `engine-events`'ten** hesaplanır. Simülasyonun iç durumu (trader türü, referans fiyat, niyet) asla özellik olarak kullanılmaz. Etiket dosyaları yalnızca hedef değişkeni ve değerlendirmeyi üretmek için okunur.

### Zaman

- **1 tick = 1 saniye** simülasyon zamanı.
- Bir komutun zamanı: `gün_başlangıcı + tick × 1000 + tick içindeki sıra`. Milisaniye cinsinden; tick içindeki sıra emirlerin zaman damgalarının çakışmasını önler.
- 50.000 komut, tick başına ortalama yaklaşık 7-8 komut demek. Bu da yaklaşık 6.500 tick, yani **yaklaşık 1,8 saatlik** bir işlem günü eder. B1'de önerilen 1, 5 ve 30 dakikalık pencereler bu süreye sığar.

### Referans fiyat

Referans fiyat basit bir random walk:

```
ref[t+1] = ref[t] + round(N(0, σ))   // tick cinsinden
```

Başlangıç değeri 10.000'dir: 1 tick = 0,01 TL olduğu için 100,00 TL'ye karşılık gelir. σ günden güne rastgele seçilir. Bu sayede "sakin gün" ve "oynak gün" çeşitliliği oluşur.

Referans fiyatı yalnızca normal trader'lar görür. Momentum trader'ları ve manipülatörler bunun yerine defter görünümünü ve son işlemleri kullanır.

---

## 2. Trader'lar

| Tür | Sayı / gün | Davranış (özet) | Veride neye benzer (B1) |
|---|---|---|---|
| Piyasa yapıcı | 2-3 | Referans fiyatın iki tarafında, birkaç seviyede kotasyon verir. Envanteri büyüdükçe fiyatı kaydırır. Referans fiyat değişince emirlerini iptal edip yeniden koyar. | Yüksek iptal oranı, kısa ömür, **iki taraflı ve simetrik**. Spoofing ve layering'in masum benzeri. |
| Gürültü trader'ı | 120-180 | Rastgele aralıklarla referans fiyat ± birkaç tick'e küçük limit emirler verir, ara sıra piyasa emri ve iptal. | Arka plan |
| Momentum trader'ı | 5-10 | Son N işlemin fiyat eğilimini izler ve eğilim yönünde agresif emir verir. | Spoofing'e "kanan" taraf, pump & dump'ın peşine takılan alıcı |
| Büyük yatırımcı | 2-3 | Gün içinde tek yönde büyük bir hedef pozisyonu dilimleyerek toplar (TWAP benzeri). | Tek yönlü baskı, büyük emirler. Spoofing'in "büyük emir" özelliğinin masum benzeri. |
| **Wash trading halkası** | 2-4 halka × 2-4 hesap | Halka içindeki hesaplar birbirine sırayla satar. Birinin koyduğu emri hemen öteki alır. Fiyat referansa yakındır, net pozisyon sıfıra yakındır. Belirli oranda halka dışıyla da işlem yapar. | B1 §3 |
| **Spoofer** | 3-5 | Döngü: bir tarafa büyük spoof emri koyar → karşı taraftaki küçük gerçek emri dolar ya da zaman aşımına uğrar → spoof emrini iptal eder. | B1 §4 |

Hesap id'leri gün başına **seed'li olarak rastgele karıştırılır.** Aksi hâlde manipülatörler hep küçük ya da hep büyük id'lerde toplanır ve model id'yi ezberler. Hesap id'si hiçbir zaman özellik olarak kullanılmaz.

### Manipülatör oranı (%5-10)

Senin başta verdiğin sayılarla manipülatör oranı %10-35 çıkıyordu. Bu yüzden gürültü trader'ı sayısı **120-180**'e çıkarıldı. Gün yapılandırması örneklenince oran %5-10 dışına çıkarsa yapılandırma **yeniden örneklenir.** Yeniden örnekleme, günün seed'inden türeyen aynı rastgele sayı üretecinden yapılır; dolayısıyla aynı seed her zaman aynı yapılandırmayı verir. Kaç deneme gerektiği `config.yaml`'a yazılır.

**Manipülatif emir oranı (%1-3):** Hesaplanma biçimi şöyle olacak:

```
manipülatif emir oranı = (spoof emirleri + wash bacakları) / gün içindeki toplam NewOrder sayısı
```

Manipülatörlerin emir sıklıkları bu oranı tutturacak şekilde ayarlanacak ve gün raporunda gösterilecek. Spoofer'ın karşı taraftaki küçük gerçek emri etiketlerde ayrı bir rol olarak tutulacak, ama bu orana **sayılmayacak**. Bu emir tek başına masumdur; anlamı ancak dizinin içinde ortaya çıkar.

---

## 3. Manipülatör parametreleri ve görülmemiş varyantlar

Her manipülatör için parametreler, kendi aralığından gün yapılandırmasında rastgele seçilir. Test günleri bilerek **eğitimde hiç görülmemiş** değerler ve biçimler içerir:

| Parametre | Eğitim ve doğrulama | Test (görülmemiş) |
|---|---|---|
| Wash halka büyüklüğü | 2-3 hesap | **4 hesap** |
| Wash: halka dışıyla işlem oranı | %0-20 | **%30-40** (daha iyi gizlenen halka) |
| Spoof büyüklüğü / seviye derinliği | 3-6× | 2-3× (daha ince) ve 8-10× |
| Spoof emrinin ömrü | 2-5 tick | 1 tick ve 8-12 tick |
| Spoof seviye sayısı | 1 seviye | **2-4 seviye = layering** |

Layering yalnızca test günlerinde, spoofing'in görülmemiş bir varyantı olarak bulunur. B4'te **ayrı raporlanır:** model tek seviyeli spoofing'i öğrenip çok seviyeli layering'i yakalayabiliyor mu?

Doğrulama günleri eğitimle aynı dağılımdan gelir; hiperparametre seçimi bu günlerle yapılır. Test günleri yalnızca son değerlendirmede açılır.

---

## 4. Günler ve semboller

- **30 gün:** `SIM-D001` … `SIM-D020` eğitim, `SIM-D021` … `SIM-D025` doğrulama, `SIM-D026` … `SIM-D030` test.
- **Her gün ayrı bir semboldür, dolayısıyla ayrı bir defteri vardır.** Bir günün açık emirleri ertesi güne taşınmaz.
- Veri gün bazında bölündüğü için aynı günün pencereleri farklı kümelere düşmez ve sızıntı olmaz (PLAN, kritik nokta 7).
- Her günün seed'i ana seed'den türetilir: `seed_gün = hash(ana_seed, gün)`. Tek bir gün diğerlerinden bağımsız olarak yeniden üretilebilir.

### Motor değişikliği: çok sembol

Motor önceden tek bir sembol için çalışıyordu ve başka sembole ait komutları atlıyordu. Karar şu: **tek süreç, sembol başına bir motor.**
- `KafkaCommandConsumer`, bir sembolün ilk komutu geldiğinde o sembol için yeni bir `MatchingEngine` ve defter oluşturur.
- Hepsi tek thread'de çalışır. Her motor yalnızca kendi sembolünün komutlarını, sırasıyla görür; bu yüzden determinizm korunur.
- Consumer group adı sembolden bağımsızdır: `matching-engine`.
- **Sembol filtresi üretimde yok.** Aynı group'ta farklı filtreli iki süreç, birbirinin sembollerini "atla + commit et" ile sessizce kaybederdi. Süreç bütün sembolleri işler. Sembolleri süreçlere bölmek gerekirse bu, partition sahipliğiyle (subscribe + rebalance) yapılmalı. Filtre yalnızca testlerde, paylaşılan Kafka container'ında testleri birbirinden ayırmak için vardır (package-private).
- **Sembol ↔ partition:** determinizm, bir sembolün bütün komutlarının tek partition'dan gelmesine dayanır, bu yüzden simülatör key = sembol kullanır (ve `enable.idempotence=true`). Motor her sembolün ilk görüldüğü partition'ı hatırlar. Aynı sembol başka bir partition'da görünürse commit etmeden durur.

**Çok partition:** "Commit edilmiş offset'e kadar olayları yayınlama" kuralı ve "replay bitmeden commit etme" kuralı **her partition için ayrı** çalışır. Bir partition replay'i bitirmiş olabilir, diğeri bitirmemiş olabilir. Bunu ayrı bir test doğrular.

`orderId`'ler sembol başına 1'den başlar, bu yüzden B3'te birleştirme anahtarı `(symbol, accountId, clientOrderId)` olur.

---

## 5. Çıktılar

Kafka'ya yalnızca komutlar gider. Etiketler bir dosya kümesine yazılır:

```
data/
├── raw/events/day=001/part-0.parquet         # günün engine-events'i (motor sırasıyla, Kafka partition/offset ile)
├── raw/manifest.json                         # git commit, gün başına seed + config, sayılar, üretim zamanı, kabul sonucu
├── sim/days/SIM-D001/config.yaml             # seed, split, sayılar, örneklenen bütün parametreler
├── sim/days/SIM-D001/report.yaml             # gün raporu (§7)
└── sim/labels/{accounts,episodes,orders_labels}/SIM-D001.parquet
```

**B3 yalnızca bu dosyaları okur, Kafka'yı asla.** Etiketler gün başına ayrı dosyadır (günler birbirinden bağımsız yeniden üretilebilsin); her klasör tek tablo olarak okunur: `pyarrow.dataset.dataset("data/sim/labels/orders_labels")`. `marketsim verify` yalnızca dosyalardan manifest sayılarını ve etiket ↔ olay birleşiminin 1:1 olduğunu doğrular.

| Dosya | Satır | Sütunlar |
|---|---|---|
| `accounts` | gün × hesap | `symbol`, `account_id`, `trader_type` (`market_maker` / `noise` / `momentum` / `large_investor` / `wash` / `spoofer`), `is_manipulator`, `group_id` (wash halkası; diğerleri için boş), `params` (JSON) |
| `episodes` | manipülasyon olayı | `symbol`, `episode_id`, `type` (`wash` / `spoof` / `layering`), `account_ids` (liste), `start_ts`, `end_ts`, `variant` (`seen` / `unseen`), `params` (JSON) |
| `orders_labels` | simülasyonun gönderdiği her emir | `symbol`, `account_id`, `client_order_id`, `tick`, `ts`, `trader_type`, `is_manipulative`, `role` (`normal` / `spoof` / `spoof_genuine_leg` / `wash_leg`), `episode_id` (boş olabilir) |

**Pencere etiketleri B3'te türetilecek.** Örneğin "bu hesap bu 5 dakikalık pencerede bir episode'a katıldı mı?" sorusunun cevabı `episodes` ve `orders_labels` dosyalarından çıkarılır.

`clientOrderId` **seed'li rastgele ve anlamsızdır**: 16 karakterlik onaltılık bir dizi (örneğin `9f2c41ab07de5513`). İçinde gün, hesap, trader türü ya da sıra bilgisi taşımaz; aksi hâlde model bu bilgiyi kimlikten okuyabilirdi. Gün içinde benzersiz olması kontrol edilir. Simülasyon kopya emir göndermez; tekrar kontrolü motorun işi.

`data/` klasörü git'e eklenmez. Veri, `config.yaml` dosyalarından her zaman yeniden üretilebilir; README'ye bunun komutu yazılır.

---

## 6. Teknik

- **Konum:** `sim/`. Python 3.12, `uv` ya da `pip` ile `pyproject.toml`.
- **Bağımlılıklar:** `confluent-kafka`, `numpy`, `pyarrow`, `pyyaml`.
- Fiyat ve miktar her zaman Python `int` olarak tutulur; float'a dönüşmez (Karar 10). Kodda `int`'e çevrilmemiş bir NumPy değerinin JSON'a yazılmasını engelleyen bir kontrol bulunur.
- **Python referans motoru (`engine_ref.py`):** Java motorunun Python kopyası. Yalnızca testler ve hızlı parametre ayarı için (`--engine local`, bir gün yaklaşık 2 sn). B3'ün verisi her zaman Kafka üzerinden Java motorundan gelir. İki motorun aynı komutlara birebir aynı olayları ürettiği Kafka testinde sınanır.
- **Lockstep'te tick'in bitişi:** ek bir "bariyer" mesajı yok. Her komutun son olayı tanınabilir (OrderRejected, taker'ı dolduran son TradeExecuted, OrderRested, SELF_TRADE_PREVENTION / NO_LIQUIDITY iptali, iptal sonucu). Tick'in bütün komutları bitince ona ait bütün olaylar alınmış olur.
- **Kafka producer:** key her zaman sembol, `enable.idempotence=true`, `acks=all`.
- **Sembol bir kez kullanılır:** motor bir sembolün defterini ve görülmüş `clientOrderId`'lerini kalıcı tutar. Simülatör motorun her `NewOrder`'a vereceği `orderId`'yi önceden bilir ve her sonucu kontrol eder. İlk `orderId` 1 değilse sembol daha önce kullanılmıştır ve gün hemen durur. Yeniden üretmek için: `docker compose down -v`. Testler `SIM-T…` sembolleri kullanır; B3 yalnızca `SIM-D…` sembollerini okumalı.
- **Ölçülen çalışma süresi:** tick başına yaklaşık 16 ms, gün başına yaklaşık 1,7 dakika, 30 gün için yaklaşık 50 dakika.
- **Eski tahmin:** Lockstep'te her tick bir gidiş-dönüş kadar sürer. Producer'ın `linger` süresi ve consumer'ın poll'u ile bu yaklaşık 10-30 ms eder. Gün başına yaklaşık 6.500 tick, gün başına **1-3 dakika**, 30 gün için **yarım saat ile 1,5 saat** arası demek. Günler ayrı semboller olduğu için gerekirse paralel çalıştırılabilir.

---

## 7. Kabul kriterleri

1. **Determinizm:** Aynı gün iki kez üretilince `orders`'a giden komutlar ve gelen olaylar birebir aynı olmalı. Bu, otomatik bir test olarak yazılacak.
2. **Gün raporu:** Her gün için kısa bir rapor üretilir ve oranlar hedef aralıkta olmalı:
   - komut ve işlem sayısı,
   - ortalama spread,
   - son işlem fiyatının referans fiyatı ne kadar takip ettiği,
   - manipülatör hesap oranı (hedef %5-10),
   - manipülatif emir oranı (hedef %1-3),
   - reddedilen emir oranı.
3. **Etiket bütünlüğü:** `orders_labels` dosyasındaki her emir için motorda tam olarak bir `OrderAccepted` ya da `OrderRejected` bulunmalı. Bu, Karar 13'teki birleştirme garantisinin doğrulamasıdır.
4. **Masum benzerler gerçekten benziyor mu?** Piyasa yapıcıların iptal oranı spoofer'larınkiyle aynı büyüklükte olmalı. Olmazsa model kolay yoldan "çok iptal = manipülatör" kuralını öğrenir. Bu kontrol gün raporunda görünecek.
5. **Simülasyon fazla kolay olmamalı.** Hesap bazında her tekil özellik için, manipülatörü normalden ayırmada **tek başına AUC** hesaplanır. Özellikler: iptal oranı, ortalama emir büyüklüğü, defterde kalma süresi (medyan), emir sıklığı.
   - Özellikler **yalnızca `engine-events`'ten** hesaplanır.
   - AUC yön bağımsızdır: `max(AUC, 1 − AUC)`.
   - Herhangi bir özellik **0,95'i aşarsa** simülasyon fazla kolay demektir. O özelliği tek başına ele veren parametreler ayarlanır.
   - **Resmî kabul (karar):** AUC, her split'in (train / val / test) bütün günleri birleştirilerek hesaplanır ve 0,95'i aşmamalıdır. Tek bir günün AUC'si (günde 10-17 manipülatörle gürültülü) yalnızca gün raporunda **uyarı** olarak görünür. Sonuç `manifest.json`'a yazılır.

---

## 8. Kararlar

| # | Konu | Karar |
|---|---|---|
| 0 | Simülasyon biçimi | Tick bazlı lockstep; aynı seed = aynı veri. Referans fiyat random walk. |
| 1 | Çok sembol | Tek süreç, sembol başına motor. Replay ve commit her partition için ayrı; bunu bir test doğrular. |
| 2 | Manipülatör oranı | Gürültü trader'ı 120-180. Oran %5-10 dışındaysa günün seed'inden deterministik yeniden örnekleme. |
| 3 | Tick | 1 tick = 1 s. Trader'ların tick içindeki sırası her tick'te seed'li karıştırılır. |
| 4 | Layering | Yalnızca test günlerinde; B4'te ayrı raporlanır. |
| 5 | Defter modülü | Ortak (`sim/book_view.py`). B3 özellikleri yalnızca `engine-events`'ten hesaplanır. |
| 6 | Kimlikler | Hesap id'leri seed'li karıştırılır. `clientOrderId` seed'li rastgele ve anlamsız. |
| 7 | Birleştirme anahtarı | `(symbol, accountId, clientOrderId)` |
| 8 | Zorluk kontrolü | Tekil özellik AUC'si 0,95'i aşmamalı (kabul kriteri 5): split başına birleşik AUC resmî ölçüt, gün başına AUC yalnızca uyarı. |
