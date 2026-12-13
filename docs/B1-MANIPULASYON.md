# Piyasa manipülasyonu: tanımlar ve verideki izleri (B1)

Bu not, gözetim modülünün (Bölüm B) neyi yakalamaya çalıştığını tanımlar. Dört manipülasyon türünü ele alıyor: wash trading, spoofing, layering, pump & dump. Her biri için şunlar var:

- tanım ve işleyiş
- bu projedeki eşleştirme motorunun olaylarında nasıl göründüğü
- yakalamak için kullanılacak özellikler (B3)
- en çok hangi masum davranışla karıştığı
- simülasyon (B2) için notlar

---

## 1. Hukuki çerçeve (kısaca)

- **Türkiye.** 6362 sayılı Sermaye Piyasası Kanunu'nun 107. maddesi piyasa dolandırıcılığını iki türe ayırır:
  - **İşlem bazlı (107/1):** Fiil olarak alım satım yapmanın yanında *emir vermek, emir iptal etmek ve emir değiştirmek* de sayılır. Yani hiç gerçekleşmeyen, iptal edilen emirler de suçun konusu olabilir. Wash trading, spoofing ve layering bu fıkraya girer.
  - **Bilgi bazlı (107/2):** Yalan, yanlış ya da yanıltıcı bilgi yaymak. Pump & dump'ın "pump" aşaması çoğunlukla buraya girer.
- **AB.** Piyasa Kötüye Kullanımı Tüzüğü (MAR, 596/2014) manipülasyonu 12. maddede tanımlar. Ek I'de manipülasyon göstergeleri sayılır. Bunlar arasında iki tanesi doğrudan bizim veriyle ilgili:
  - gerçek sahipliği değiştirmeyen işlemler (wash trading),
  - en iyi alış/satış fiyatının ya da emir defterinin görünümünü değiştirip gerçekleşmeden geri çekilen emirler (spoofing ve layering).
- **ABD.** Dodd-Frank Yasası, spoofing'i Commodity Exchange Act'e ayrı bir yasak olarak ekledi: *"bidding or offering with the intent to cancel the bid or offer before execution"*, yani gerçekleşmeden önce iptal etme niyetiyle emir vermek. Bu yasağa dayanan ilk ceza mahkûmiyeti Michael Coscia davasıdır (2015). 2010'daki "flash crash" ile ilişkilendirilen Navinder Sarao da E-mini vadeli işlemlerinde spoofing yapmıştır.

**Bizim için önemli olan:** Bu tanımların hepsi **niyete** dayanır. Bir emri iptal etmek tek başına suç değildir. Piyasa yapıcılar her gün binlerce emri iptal eder. Model niyeti göremez; yalnızca niyetin bıraktığı **davranış kalıbını** görebilir. Bu yüzden modelin çıktısı "suçlu" kararı değil, insanın incelemesi gereken bir **alarm**dır ve gerekçesiyle birlikte gelmelidir (B5).

---

## 2. Verimizde ne görünüyor, ne görünmüyor

Gözetim tarafı yalnızca motorun `engine-events` topic'ine yazdığı olayları görür. Bu olayların biçimi Karar 10 ve Karar 13'te tanımlı.

| Olay | Taşıdığı bilgi | Gözetim için kullanımı |
|---|---|---|
| `OrderAccepted` | `orderId`, `accountId`, `clientOrderId`, yön, tür, fiyat, miktar, `sequence`, `timestamp` | Emrin doğuşu; büyüklüğü ve fiyatı |
| `OrderRested` | Deftere yazılan kalan miktar | Emrin defterde *görünür* hâle geldiği an |
| `TradeExecuted` | maker/taker emir ve hesapları, taker yönü, fiyat, miktar | Kim kiminle, hangi fiyattan işlem yaptı |
| `OrderCancelled` | iptal edilen miktar ve sebep (`USER_REQUESTED`, `NO_LIQUIDITY`, `SELF_TRADE_PREVENTION`) | Emrin ölümü; ömrü ve gerçekleşmeden iptal edilip edilmediği |
| `OrderRejected` | sebep (`INVALID_*`, `DUPLICATE_CLIENT_ORDER_ID`) | Gürültü; az sayıda |

**Türetilebilenler:**
- **Herhangi bir andaki emir defteri.** Olaylar sırayla yeniden oynatılarak kurulabilir: `OrderRested` ekler, `TradeExecuted` maker'ın miktarını düşürür, `USER_REQUESTED` sebepli `OrderCancelled` siler. Motor deterministik olduğu için bu kurulum birebir doğrudur. Spoofing ve layering özelliklerinin çoğu, emrin verildiği andaki defteri gerektirir; örneğin "emir en iyi fiyata ne kadar uzak?" ya da "o seviyedeki toplam miktarın yüzde kaçı?".
- **Emrin ömrü.** `OrderCancelled.timestamp − OrderAccepted.timestamp`.
- **Hesap bazında net pozisyon, hacim ve kâr/zarar.** `TradeExecuted` olaylarından hesaplanır.

**Görünmeyenler** (bunlar sınırlarımızı belirler):
- **Hesapların gerçek sahipleri.** Bir wash trading halkasındaki A ve B hesaplarının aynı kişiye ait olduğu veride yazmaz. Bunu ancak davranıştan, örneğin hep birbirleriyle işlem yapmalarından, çıkarabiliriz. B4'teki graf özelliklerinin sebebi bu.
- **Haber ve sosyal medya.** Pump & dump'ın bilgi tarafı yok. Yalnızca işlem izini görüyoruz.
- **Başka piyasalar.** Gerçekte spoofer bir piyasada fiyatı itip başka bir piyasada kâr edebilir. Bizde tek sembol ve tek piyasa var.
- **Emir değiştirme.** Motorda "değiştir" komutu yok. Değiştirme, iptal ve ardından yeni emir olarak görünür. Bu, layering'deki "iptal et, yeniden koy" döngüsünü belirginleştirir.

**Motorun bir kuralı tespiti doğrudan etkiliyor:** Self-trade önleme (Karar 8) yüzünden bir hesap kendisiyle işlem yapamaz. Bu yüzden wash trading bizde **en az iki hesapla** yapılmak zorunda. Bunu deneyen ama beceremeyen hesaplar da iz bırakır: `SELF_TRADE_PREVENTION` sebepli iptaller.

---

## 3. Wash trading (hayali işlem)

**Tanım.** Aynı kişinin ya da birlikte hareket eden bir grubun kendi aralarında alım satım yapmasıdır. Gerçek sahiplik değişmez, yani risk el değiştirmez. Amaç, işlem hacmini ve ilgiyi olduğundan büyük göstermek ya da fiyatı bir seviyede "basmak"tır.

**Bizdeki işleyişi.** A ve B hesapları aynı kişiye ait olsun. A 100 TL'den 10 adet satış emri koyar, B hemen o emri alır. Biraz sonra B satar, A alır. Fiyat neredeyse hiç değişmez, ama "işlem hacmi" oluşur. Hesap sayısı arttıkça halka büyür (A→B→C→A).

**Verideki izi:**
- `TradeExecuted` olaylarında aynı hesap çiftlerinin (maker, taker) tekrar tekrar karşılaşması
- Grubun hesaplarının toplam net pozisyonunun sıfıra yakın, hacminin ise yüksek olması (al-sat-al-sat)
- Bir emir defterde yeni belirmişken hemen grup içinden biri tarafından alınması. Emrin ömrü çok kısadır ve karşı taraf rastgele değildir.
- İşlemlerin fiyatı pek etkilememesi: yüksek hacim, düşük fiyat hareketi
- Grup içi işlemlerin zamanlamasının düzenli olması
- Yan iz: `SELF_TRADE_PREVENTION` iptalleri. Kendi kendine eşleşmeyi deneyip motora takılan hesaplar.

**Özellikler (hesap × zaman penceresi):**
- **Karşı taraf yoğunluğu:** İşlemlerin yüzde kaçı en sık işlem yapılan 1-2 hesapla? Herfindahl endeksi ile ölçülebilir.
- **Net pozisyon / toplam hacim** (wash'ta sıfıra yakın)
- **Gidiş-dönüş sayısı:** Aynı karşı tarafla kısa sürede hem alış hem satış
- **Graf özellikleri (B4):** Hesaplar düğüm, işlemler kenar. Kenar ağırlıkları, küçük kapalı döngüler, karşılıklılık (A→B ve B→A)
- `SELF_TRADE_PREVENTION` iptal sayısı

**Karıştığı masum davranış.** İki piyasa yapıcı sık sık birbiriyle işlem yapabilir. İkisi de alış ve satış tarafında sürekli emir tutar ve net pozisyonları sıfıra yakındır. Farkı şurada: piyasa yapıcının karşı tarafları çeşitlidir. Herkesle işlem yapar ve emirleri defterde uzun süre bekler. Wash grubu ise neredeyse yalnızca kendi içinde işlem yapar.

**Simülasyon (B2) için:**
- Halka büyüklüğü (2-5 hesap), işlem sıklığı, emir büyüklüğü ve fiyat sapması rastgele seçilmeli.
- Halkanın her zaman yalnızca kendi içinde işlem yapması gerekmez. Arada dışarıyla da işlem yapan halkalar olmalı, yoksa model "yalnızca kendi içinde işlem yapan" kuralını ezberler.
- Masum bir karşılaştırma grubu olarak sık birbiriyle karşılaşan iki piyasa yapıcı eklenmeli.

---

## 4. Spoofing (aldatıcı emir)

**Tanım.** Gerçekleşmesi istenmeyen büyük bir emir verip piyasaya sahte bir arz ya da talep sinyali göndermek, ardından karşı tarafta asıl istenen işlemi yapıp sahte emri iptal etmektir.

**Bizdeki işleyişi.** Spoofer 100 TL'den ucuza satmak istemiyor, ama alıcı da yok. Önce 99 TL'ye büyük bir **alış** emri koyar; bu, o seviyedeki diğer emirlerin toplamının birkaç katıdır. Defteri izleyen trader'lar talebin güçlü olduğunu düşünüp fiyatları yukarı çeker, satış tarafındaki emirlerini geri çeker ya da alıma geçer. Spoofer'ın 100 TL'deki küçük **satış** emri bu sırada dolar. Spoofer ardından 99 TL'deki büyük alış emrini **iptal eder**. Bu döngü saniyeler içinde biter ve defalarca tekrarlanır.

**Verideki izi** (olay sırasıyla):
1. Büyük emir için `OrderAccepted` ve `OrderRested`. Emir, o fiyat seviyesinin önemli bir kısmını oluşturur.
2. Aynı hesabın karşı taraftaki küçük emri için `TradeExecuted`.
3. Büyük emir için kısa süre içinde `OrderCancelled (USER_REQUESTED)`. Emir hiç ya da çok az dolmuştur.

Bunların **tek bir hesapta, bu sırayla ve tekrar tekrar** görülmesi tipik izdir.

**Özellikler:**
- **İptal oranı:** iptal edilen miktar / verilen miktar
- **Dolma oranı, emir büyüklüğüne göre:** Büyük emirler hiç dolmuyor, küçük emirler doluyorsa bu güçlü bir sinyaldir.
- **Emir ömrü:** Özellikle büyük emirlerin defterde kalma süresi
- **Büyüklük / seviye derinliği:** Emir verildiği anda o fiyat seviyesinin yüzde kaçı? Defterin yeniden kurulması gerekir.
- **En iyi fiyata uzaklık:** Spoof emri genelde en iyi fiyata yakın ama tam üstünde değil; dolma riskini düşük tutmak için.
- **Yön asimetrisi:** İptal edilen hacim bir tarafta, gerçekleşen hacim öbür tarafta mı?
- **Zamanlama:** Karşı taraftaki dolumdan sonra büyük emir ne kadar hızlı iptal ediliyor?
- **Fiyat etkisi:** Büyük emir verilmeden önceki ve verildikten sonraki orta fiyat farkı

**Karıştığı masum davranış.** **Piyasa yapıcı.** Bu, PLAN'daki "kritik nokta 6" ve B4'teki hata analizinin konusudur. Piyasa yapıcı da çok emir iptal eder ve emirleri kısa ömürlüdür. Farklar şunlar:
- Piyasa yapıcı **iki tarafta da simetrik** emir tutar, spoofer **tek tarafta** büyük emir koyar.
- Piyasa yapıcının emirleri o seviyenin **küçük bir kısmıdır**.
- Piyasa yapıcının iptalleri fiyat değişince olur. Spoofer'ın iptalleri ise **kendi karşı taraf işleminden hemen sonra** gelir.

Bu farklar özellik olarak mutlaka modele verilmeli. Verilmezse en çok yanlış alarm piyasa yapıcılardan gelir.

**Simülasyon (B2) için:**
- Spoof emrinin büyüklük çarpanı, en iyi fiyata uzaklığı, ömrü ve tekrar sıklığı rastgele seçilmeli.
- Bazı spoofer'lar karşı tarafta hiç dolum alamamalı. Gerçekte her deneme başarılı olmaz.
- **Defteri izleyip tepki veren** trader'lar gerekli. Spoofing ancak onları kandırarak işe yarar. Hiç tepki veren yoksa spoofer'ın fiyat etkisi sıfır olur ve "fiyat etkisi" özelliği anlamsızlaşır.

---

## 5. Layering (katmanlı emir)

**Tanım.** Spoofing'in çok seviyeli biçimidir. Tek bir büyük emir yerine **birden fazla fiyat seviyesine** yayılmış emirler koyarak defterin bir tarafını kalın gösterir. Amaç ve döngü aynıdır: karşı tarafta işlem yap, katmanları toplu iptal et.

**Bizdeki işleyişi.** Hesap 99, 98, 97 ve 96 TL'ye 5'er adet alış emri koyar. Alış tarafı derin görünür. 100 TL'deki satış emri dolunca dört alış emrinin hepsi aynı anda iptal edilir. Sonra döngü yeniden başlar.

**Verideki izi:**
- Bir hesaptan, aynı yönde ve ardışık fiyatlarda, birkaç milisaniye içinde **birden çok `OrderAccepted`**
- Karşı tarafta `TradeExecuted`
- Ardından katmanların **toplu `OrderCancelled`** olayları: kısa sürede, aynı hesaptan, aynı yönde
- Motorda emir değiştirme olmadığı için katmanı fiyata göre kaydırmak da iptal ve yeni emir olarak görünür. Bu, iptal sayısını daha da artırır.

**Özellikler:** Spoofing özelliklerine ek olarak:
- **Pencere içinde aynı yönde aynı anda dolu olan fiyat seviyesi sayısı**
- **Toplu iptal:** Aynı hesaptan, örneğin 100 ms içinde, aynı yönde birden çok iptal
- **Bir tarafın toplam derinliğindeki payı:** Hesabın emirleri, en iyi N seviyedeki toplam miktarın yüzde kaçı?
- **Döngü düzenliliği:** koy, karşı tarafta işlem, toplu iptal; sonra tekrar

**Karıştığı masum davranış.** Piyasa yapıcılar da birden çok seviyeye emir koyar ve fiyat değişince hepsini birlikte günceller. Farkı yine simetride ve iptal zamanlamasındadır. Piyasa yapıcı **iki tarafta** katman tutar ve emirlerini **fiyat hareketine** göre günceller. Layering yapan hesap katmanlarını **tek tarafta** tutar ve **kendi işleminden sonra** iptal eder.

**Simülasyon (B2) için:** Katman sayısı, seviyeler arası adım, toplam büyüklük ve döngü süresi rastgele seçilmeli. B4'teki genelleme testi için iyi bir aday: model eğitimde tek seviyeli spoofing'i görüp testte çok seviyeli layering'i yakalayabiliyor mu?

---

## 6. Pump & dump (şişir ve boşalt)

**Tanım.** Bir grup, bir varlığı ucuzdan toplar ("accumulation"). Fiyatı yapay olarak yükseltir ("pump"): gerçekte genellikle yanıltıcı haber, sosyal medya ya da Telegram ve WhatsApp grupları ile. Ardından yükselen fiyattan, peşine takılan yatırımcılara satar ("dump"). Bilgi tarafı SPKn 107/2'ye, işlem tarafı 107/1'e girer.

**Bizdeki işleyişi.** Bilgi kanalı olmadığı için yalnızca işlem tarafını simüle edebiliyoruz:
1. **Toplama:** Grup hesapları sessizce, küçük limit emirlerle alır.
2. **Şişirme:** Grup hesapları kısa sürede peş peşe **agresif alış** yapar (MARKET emri ya da karşı tarafı geçen LIMIT emri) ve fiyatı yukarı taşır. Momentum trader'ları yükselişi görüp alıma katılır.
3. **Boşaltma:** Grup hesapları biriktirdiklerini momentum alıcılarına satar. Fiyat geri düşer.

**Verideki izi:**
- **Toplama aşaması:** Grubun hesaplarının pozisyonu sessizce artar. Bu aşamayı tek başına masum birikimden ayırmak zordur.
- **Şişirme aşaması:** `TradeExecuted` olaylarında **taker yönü = BUY** ve taker'lar az sayıda hesapta yoğunlaşır. Fiyat kısa sürede belirgin şekilde artar. Dikkat: bu artışı yalnızca grup değil, peşine takılan masum hesaplar da sürdürür.
- **Boşaltma aşaması:** Aynı hesaplar **net satıcıya döner**, karşı tarafları büyük ölçüde şişirme aşamasında alıma katılan hesaplardır. Fiyat düşer.
- **Kâr/zarar asimetrisi:** Grup kârda, yükselişe geç katılanlar zararda kapanır.

**Özellikler:**
- **Fiyat hareketi pencereleri:** Hesabın agresif alışlarından önceki ve sonraki fiyat değişimi
- **Taker yoğunluğu:** Fiyatı artıran agresif alış hacminin yüzde kaçı az sayıda hesaptan?
- **Pozisyon dönüşü:** Hesabın net pozisyonunun kısa sürede alıcıdan satıcıya dönmesi
- **Pencere bazında gerçekleşmiş kâr ve zamanlaması:** Satışlar zirveye yakın mı?
- **Koordinasyon:** Birden çok hesabın aynı pencerede, aynı yönde agresif işlem yapması. Grafta birlikte hareket eden hesaplar olarak görünür.

**Karıştığı masum davranış.**
- **Büyük yatırımcı:** Pozisyon toplamak isteyen büyük alıcı da fiyatı yukarı iter. Fark, büyük yatırımcının **kısa sürede satıcıya dönmemesidir**.
- **Momentum trader'ı:** Yükselişe katılıp düşüşte satar, ama fiyatı **başlatan** değil **takip eden** taraftadır.

Pump & dump'ı ayırmak için tek bir an yetmez; **toplama, şişirme ve boşaltma dizisinin bütünü** gerekir. Bu yüzden diğer türlerden daha uzun bir pencereye bakmak gerekir.

**Simülasyon (B2) için:**
- Grup büyüklüğü, toplama süresi, şişirme hızı ve boşaltma süresi rastgele seçilmeli.
- **Momentum trader'ları şart.** Onlar olmadan "dump" edilecek alıcı yoktur ve senaryo gerçekçi olmaz.
- PLAN'da bu tür opsiyonel. Zaman kısıtlıysa en son eklenecek olan bu.

---

## 7. Özet: hangi özellik neyi yakalar

| Özellik (hesap × pencere) | Wash | Spoofing | Layering | Pump & dump | En çok karıştığı masum davranış |
|---|:-:|:-:|:-:|:-:|---|
| İptal oranı | | ● | ● | | Piyasa yapıcı |
| Emir ömrü (özellikle büyük emirler) | ○ | ● | ● | | Piyasa yapıcı |
| Büyüklük / seviye derinliği | | ● | ● | | Büyük yatırımcı |
| Aynı yönde dolu seviye sayısı | | | ● | | Piyasa yapıcı (ama iki taraflı) |
| Toplu iptal | | ○ | ● | | Piyasa yapıcı |
| Yön asimetrisi (iptal bir tarafta, işlem öbür tarafta) | | ● | ● | | — |
| Karşı taraf yoğunluğu | ● | | | ○ | İki piyasa yapıcı |
| Net pozisyon / hacim | ● | | | ○ | Piyasa yapıcı |
| `SELF_TRADE_PREVENTION` iptalleri | ● | | | | — |
| Fiyat etkisi (öncesi/sonrası) | ○ | ● | ● | ● | Momentum trader'ı |
| Taker yoğunluğu + pozisyon dönüşü | | | | ● | Büyük yatırımcı |
| Graf: döngüler, karşılıklılık, birlikte hareket | ● | | | ● | — |

● güçlü sinyal, ○ yardımcı sinyal

Tablodan çıkan sonuç: **Piyasa yapıcı** dört türün üçüyle karışıyor. Model için en zor ve en öğretici durum bu. B4'teki hata analizi buraya odaklanmalı.

---

## 8. B2 ve B3 için çıkarımlar

1. **Etiket birimi: hesap × zaman penceresi.** Tek bir emri "manipülatif" diye etiketlemek anlamsızdır. Spoofer'ın küçük emri tek başına masumdur, kalıp ancak dizide görünür. Gerçek etiketler (ground truth) ayrı bir dosyaya, `clientOrderId` ile birlikte yazılır ve Kafka'ya **gitmez**. Python tarafı bunları motorun olaylarıyla `(accountId, clientOrderId)` üzerinden birleştirir (Karar 13).
2. **Pencere uzunluğu türe göre farklıdır.** Spoofing ve layering saniyeler ya da dakikalar içinde olur. Wash trading dakikalar ya da saatler sürer. Pump & dump daha uzundur. Birden fazla pencere boyu (örneğin 1, 5 ve 30 dakika) aynı anda kullanılmalı.
3. **Masum ama benzer hesaplar zorunlu.** Piyasa yapıcı, büyük yatırımcı ve momentum trader'ı simülasyonda olmazsa model "çok iptal eden = manipülatör" gibi basit bir kural öğrenir. Bu kural gerçekte en çok yanlış alarmı üretir. (PLAN, kritik nokta 6)
4. **Parametreler rastgele, testte görülmemiş varyantlar.** Eğitimde örneğin yalnızca 2 hesaplı wash halkaları ve tek seviyeli spoofing; testte 4 hesaplı halkalar ve layering. Bu, B4'teki genelleme testinin temelini oluşturur.
5. **Veri sızıntısı yok.** Eğitim, doğrulama ve test verisi farklı simülasyon "günlerinden" gelir. Aynı günün pencereleri farklı kümelere dağıtılmaz. (PLAN, kritik nokta 7)
6. **Değerlendirme: PR-AUC, türe göre recall ve günlük alarm sayısı.** Manipülatörler azınlık olduğu için accuracy yanıltıcıdır. (PLAN, kritik nokta 8)
7. **Açıklama (B5) özelliklerle uyumlu olmalı.** Bu nottaki özellikler insanın okuyabileceği gerekçelere doğrudan çevrilebilmeli. Örneğin: "Bu hesap 5 dakikada 40 alış emri koyup %95'ini gerçekleşmeden iptal etti. Aynı sürede satış tarafında 12 işlem yaptı."

---

## Kaynaklar

- SPK, [Sermaye Piyasasında Piyasa Dolandırıcılığı (Manipülasyon)](https://www.spk.gov.tr/yatirimcilar/sermaye-piyasasinda-piyasa-dolandiriciligi-manipulasyon)
- SPK, [İşlem Bazlı Piyasa Dolandırıcılığı](https://spk.gov.tr/yatirimcilar/sermaye-piyasasinda-piyasa-dolandiriciligi-manipulasyon/islem-bazli-piyasa-dolandiriciligi)
- SPK, [Bilgi Bazlı Piyasa Dolandırıcılığı](https://spk.gov.tr/yatirimcilar/sermaye-piyasasinda-piyasa-dolandiriciligi-manipulasyon/bilgi-bazli-piyasa-dolandiriciligi)
- Regulation (EU) No 596/2014 (MAR), [Annex I: manipülasyon göstergeleri](https://legislation.gov.uk/eur/2014/596/annex/I/2014-04-16) (İngiltere'deki kopyası; AB'deki güncel metin için EUR-Lex)
- Commission Delegated Regulation (EU) 2016/522, [EUR-Lex](https://eur-lex.europa.eu/eli/reg/2016/522/oj): Ek I göstergelerine örnek uygulamalar
- Milbank, ["Spoofing" in Financial Markets](https://clsbluesky.law.columbia.edu/2015/12/02/milbank-discusses-spoofing-in-financial-markets/) (CLS Blue Sky Blog): Dodd-Frank tanımı ve Sarao davası
- Cleary Gottlieb, [Federal Spoofing Conviction](https://clsbluesky.law.columbia.edu/2017/08/16/cleary-gottlieb-discusses-federal-spoofing-conviction/) (CLS Blue Sky Blog): Coscia davası
