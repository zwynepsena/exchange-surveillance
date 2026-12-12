# Başlarken — Aşama A1

Bu klasörde projenin iskeleti ve testleri hazır. **Senin işin, iki dosyadaki `TODO`'ları doldurup bütün testleri yeşile çevirmek.**

Şu an 42 testin hepsi kırmızı. Bu normal, çünkü metotlar henüz `UnsupportedOperationException` fırlatıyor.

---

## Kurulum (bir kerelik)

1. **JDK 21** gerekiyor. Terminalde `java -version` yaz, 21 değilse:
   - IntelliJ: *File → Project Structure → SDK → Add SDK → Download JDK → 21* (Temurin veya Corretto)
   - ya da terminalden: `brew install openjdk@21`
2. IntelliJ'de *File → Open* ile bu klasörü aç. `pom.xml`'i görünce Maven projesi olarak tanıyacak ve JUnit'i kendisi indirecek.
3. Testleri çalıştırmak için:
   - IntelliJ: `src/test/java` klasörüne sağ tıkla → *Run 'All Tests'*
   - ya da terminal: `mvn test`

---

## Dosya haritası

```
src/main/java/com/exchange/engine/
├── model/
│   ├── Side.java              ✅ hazır   BUY / SELL
│   ├── OrderType.java         ✅ hazır   LIMIT / MARKET
│   └── Order.java             ✅ hazır   emir (fill(), isFilled() dahil)
├── command/
│   ├── NewOrderCommand.java   ✅ hazır   dışarıdan gelen "yeni emir" isteği
│   └── CancelCommand.java     ✅ hazır   dışarıdan gelen "iptal" isteği
├── event/                     ✅ hazır   motorun yayınladığı olaylar (fraud tarafı ileride bunları dinleyecek)
├── book/
│   ├── OrderBook.java         ✅ hazır   defter arayüzü — ÖNCE BUNU OKU
│   └── TreeMapOrderBook.java  ✏️  SEN   ← 1. adım
└── MatchingEngine.java        ✏️  SEN   ← 2. adım

src/test/java/com/exchange/engine/
├── book/OrderBookContractTest.java      defter testleri (12)
├── MatchingEngineContractTest.java      motor testleri (25)
├── RandomizedEngineContractTest.java    rastgele 5.000 emirle kural kontrolü (5 seed)
└── support/BookInvariants.java          defterin HER ZAMAN sağlaması gereken kurallar
```

`*ContractTest` sınıfları `abstract`. Hangi defterle çalışacaklarını `TreeMap...Test` sınıfları söylüyor. A2'de `ArrayOrderBook` yazınca sadece 3 küçük sınıf daha ekleyeceğiz, aynı 42 test onu da test edecek.

---

## Önerilen sıra

### Adım 1 — Okuma (30 dk)
- `OrderBook.java`: her metodun ne yapması gerektiği yorumlarda yazıyor.
- `Order.java` ve `event/` klasörü.
- `OrderBookContractTest.java`: testler aslında "nasıl davranmalı" belgesi.

### Adım 2 — `TreeMapOrderBook` (1-2 saat)
```bash
mvn test -Dtest=TreeMapOrderBookTest
```
12 test yeşil olunca bitti demektir. Önerilen sıra: `add` → `bestPrice` → `peekBest` → `get` → `orderCount` → `pollBest` → `remove` → `quantityAt` → `priceLevels` → `ordersAt`.

### Adım 3 — `MatchingEngine` (2-4 saat)
```bash
mvn test -Dtest=TreeMapMatchingEngineTest
```
Önerilen sıra:
1. `submit` içindeki doğrulama (TODO 1) → `Validation` testleri yeşile döner
2. `submit` TODO 2 + TODO 4 (`match`'i şimdilik boş bırak) → `Resting` testleri
3. `crosses` + `match` → `LimitMatching` testleri
4. MARKET kalan kısmı → `Market` testleri
5. `cancel` → `Cancel` testleri

### Adım 4 — Rastgele test (son kontrol)
```bash
mvn test -Dtest=TreeMapRandomizedEngineTest
```
Elle yazılan testlerin kaçırdığı hataları yakalar. Bir seed kırmızıysa hata mesajı hangi kuralın bozulduğunu söyler.

### Adım 5 — Hepsi
```bash
mvn test
```
42/42 yeşil olunca **A1 bitti.** Git'e commit et ve bana haber ver, kodu birlikte gözden geçirelim.

---

## Takılırsan

- **Önce testin adına ve mesajına bak.** Örneğin `KRİTİK: İşlem fiyatı defterde bekleyen (maker) emrin fiyatıdır` testi kırmızıysa, `TradeExecuted` olayına taker'ın fiyatını yazıyorsun demektir.
- **Olay sırası önemli.** Testler olayları sırasıyla karşılaştırıyor: `OrderAccepted` → `TradeExecuted`'lar → `OrderRested` / `OrderCancelled`.
- **Sonsuz döngü mü var?** `match` içindeki `while` koşulunu kontrol et: taker dolmuş mu, karşı taraf boş mu, fiyatlar kesişiyor mu?
- Takıldığın yeri bana yazabilirsin. Önce ipucu veririm, cevabı söylemem 🙂

---

## Mülakat için not al

Kodu yazarken şu soruların cevabını bir kenara not et (README'nin "Tasarım kararları" bölümü bunlardan oluşacak):
- Neden fiyat `long`? Neden `double` değil?
- Neden aynı fiyatta öncelik için zaman damgası değil `sequence` kullanılıyor?
- `ordersById` olmasaydı ne olurdu?
- İşlem fiyatı neden maker'ın fiyatı?
- Bu sınıf neden thread-safe değil ve bu neden sorun değil?
