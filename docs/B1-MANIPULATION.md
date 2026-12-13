# Market manipulation: definitions and their traces in our data (B1)

This note defines what the surveillance module (part B) tries to catch. It covers four types of manipulation: wash trading, spoofing, layering, and pump & dump. For each one it gives:

- the definition and how it works
- how it shows up in the events of this project's matching engine
- the features to use for detection (B3)
- the innocent behaviour it is most often confused with
- notes for the simulation (B2)

---

## 1. Legal framework (briefly)

- **Türkiye.** Article 107 of the Capital Markets Law No. 6362 splits market fraud into two kinds:
  - **Transaction-based (107/1):** Besides actual buying and selling, *placing, cancelling and modifying orders* also count. So orders that never execute, or are cancelled, can be the subject of the offence. Wash trading, spoofing and layering fall under this paragraph.
  - **Information-based (107/2):** Spreading false, wrong or misleading information. The "pump" phase of a pump & dump usually falls here.
- **EU.** The Market Abuse Regulation (MAR, 596/2014) defines manipulation in Article 12. Annex I lists indicators of manipulation. Two of them relate directly to our data:
  - transactions that do not change beneficial ownership (wash trading),
  - orders that change the best bid/offer or the look of the order book and are withdrawn before execution (spoofing and layering).
- **US.** The Dodd-Frank Act added spoofing to the Commodity Exchange Act as a separate prohibition: *"bidding or offering with the intent to cancel the bid or offer before execution"*. The first criminal conviction under it was the Michael Coscia case (2015). Navinder Sarao, linked to the 2010 "flash crash", also spoofed E-mini futures.

**What matters for us:** All of these definitions rest on **intent**. Cancelling an order is not an offence by itself. Market makers cancel thousands of orders every day. A model cannot see intent; it can only see the **behaviour pattern** intent leaves behind. So the model's output is not a "guilty" verdict but an **alert** for a human to review, and it must come with its reasons (B5).

---

## 2. What our data shows, and what it doesn't

The surveillance side sees only the events the engine writes to the `engine-events` topic. Their format is defined in decisions 10 and 13 (PLAN.md).

| Event | Information carried | Use for surveillance |
|---|---|---|
| `OrderAccepted` | `orderId`, `accountId`, `clientOrderId`, side, type, price, quantity, `sequence`, `timestamp` | The order's birth; its size and price |
| `OrderRested` | Remaining quantity written to the book | The moment the order becomes *visible* in the book |
| `TradeExecuted` | maker/taker orders and accounts, taker side, price, quantity | Who traded with whom, at what price |
| `OrderCancelled` | cancelled quantity and reason (`USER_REQUESTED`, `NO_LIQUIDITY`, `SELF_TRADE_PREVENTION`) | The order's death; its lifetime and whether it was cancelled without executing |
| `OrderRejected` | reason (`INVALID_*`, `DUPLICATE_CLIENT_ORDER_ID`) | Noise; rare |

**What can be derived:**
- **The order book at any moment.** It can be rebuilt by replaying events in order: `OrderRested` adds, `TradeExecuted` reduces the maker's quantity, `OrderCancelled` with reason `USER_REQUESTED` removes. Since the engine is deterministic, the rebuild is exact. Most spoofing and layering features need the book as it was when the order was placed; for example "how far is the order from the best price?" or "what share of the total quantity at that level is it?".
- **Order lifetime.** `OrderCancelled.timestamp − OrderAccepted.timestamp`.
- **Net position, volume and P&L per account.** Computed from `TradeExecuted` events.

**What is not visible** (this sets our limits):
- **The real owners of accounts.** The data does not say that accounts A and B in a wash-trading ring belong to the same person. We can only infer it from behaviour, for example from always trading with each other. That is the reason for the graph features in B4.
- **News and social media.** The information side of pump & dump is missing. We only see the trading trace.
- **Other markets.** In reality a spoofer can push the price in one market and profit in another. We have a single market.
- **Order modification.** The engine has no "modify" command. A modification shows up as a cancel followed by a new order. This makes the "cancel, re-place" cycle of layering more visible.

**One engine rule directly affects detection:** Because of self-trade prevention (decision 8), an account cannot trade with itself. So in our data wash trading must use **at least two accounts**. Accounts that try it and fail also leave a trace: cancels with reason `SELF_TRADE_PREVENTION`.

---

## 3. Wash trading

**Definition.** The same person, or a group acting together, trading among themselves. Beneficial ownership does not change, so no risk changes hands. The goal is to make trading volume and interest look larger than they are, or to "pin" the price at a level.

**How it works here.** Say accounts A and B belong to the same person. A places a sell order for 10 shares at 100 TRY, and B immediately takes it. A bit later B sells and A buys. The price barely moves, but "trading volume" appears. With more accounts the ring grows (A→B→C→A).

**Trace in the data:**
- The same (maker, taker) account pairs meeting again and again in `TradeExecuted` events
- The group's combined net position near zero while its volume is high (buy-sell-buy-sell)
- An order taken by a group member right after it appears in the book. The order's lifetime is very short and the counterparty is not random.
- Trades having little effect on price: high volume, low price movement
- Regular timing of trades within the group
- Side trace: `SELF_TRADE_PREVENTION` cancels. Accounts that tried to match with themselves and were stopped by the engine.

**Features (account × time window):**
- **Counterparty concentration:** What share of trades is with the 1-2 most frequent counterparties? Can be measured with the Herfindahl index.
- **Net position / total volume** (near zero for wash trading)
- **Round trips:** Both buying and selling with the same counterparty within a short time
- **Graph features (B4):** Accounts as nodes, trades as edges. Edge weights, small closed cycles, reciprocity (A→B and B→A)
- Number of `SELF_TRADE_PREVENTION` cancels

**Innocent behaviour it is confused with.** Two market makers can trade with each other often. Both keep orders on both the bid and the ask, and both have net positions near zero. The difference: a market maker's counterparties are diverse. It trades with everyone, and its orders wait in the book a long time. A wash group trades almost only within itself.

**For the simulation (B2):**
- Ring size (2-5 accounts), trade frequency, order size and price deviation should be randomised.
- A ring need not always trade only within itself. There should be rings that also trade with outsiders, otherwise the model memorises the rule "trades only within itself".
- As an innocent comparison group, add two market makers that often meet each other.

---

## 4. Spoofing

**Definition.** Placing a large order that is not meant to execute, to send the market a false supply or demand signal, then making the trade actually wanted on the other side and cancelling the fake order.

**How it works here.** The spoofer wants to sell at 100 TRY rather than cheaper, but there are no buyers. First it places a large **buy** order at 99 TRY, several times the total of the other orders at that level. Traders watching the book think demand is strong: they move prices up, pull their sell orders, or start buying. Meanwhile the spoofer's small **sell** order at 100 TRY fills. The spoofer then **cancels** the large buy order at 99 TRY. The cycle finishes within seconds and is repeated many times.

**Trace in the data** (in event order):
1. `OrderAccepted` and `OrderRested` for the large order. The order makes up a significant part of that price level.
2. `TradeExecuted` for the same account's small order on the other side.
3. `OrderCancelled (USER_REQUESTED)` for the large order shortly after. The order filled not at all, or very little.

The typical trace is seeing these **in one account, in this order, again and again**.

**Features:**
- **Cancel ratio:** cancelled quantity / placed quantity
- **Fill ratio by order size:** If large orders never fill while small ones do, that is a strong signal.
- **Order lifetime:** Especially how long large orders stay in the book
- **Size / level depth:** What share of the price level is the order at the time it is placed? Needs the book to be rebuilt.
- **Distance from the best price:** A spoof order is usually close to the best price but not right on it, to keep the risk of filling low.
- **Side asymmetry:** Is the cancelled volume on one side and the executed volume on the other?
- **Timing:** How fast is the large order cancelled after the fill on the other side?
- **Price impact:** The difference in mid price before and after the large order is placed

**Innocent behaviour it is confused with.** **The market maker.** This is "critical point 6" in PLAN.md and the subject of the error analysis in B4. A market maker also cancels many orders, and its orders are short-lived. The differences:
- A market maker keeps orders **symmetrically on both sides**; a spoofer places a large order on **one side**.
- A market maker's orders are a **small part** of their level.
- A market maker cancels when the price changes. A spoofer cancels **right after its own trade on the other side**.

These differences must be given to the model as features. Otherwise most false alerts will come from market makers.

**For the simulation (B2):**
- The spoof order's size multiplier, distance from the best price, lifetime and repetition rate should be randomised.
- Some spoofers should get no fill at all on the other side. In reality not every attempt succeeds.
- Traders that **watch the book and react** are required. Spoofing only works by fooling them. If nobody reacts, the spoofer's price impact is zero and the "price impact" feature becomes meaningless.

---

## 5. Layering

**Definition.** The multi-level form of spoofing. Instead of one large order, it places orders spread over **several price levels** to make one side of the book look thick. The goal and the cycle are the same: trade on the other side, cancel the layers together.

**How it works here.** An account places buy orders for 5 shares each at 99, 98, 97 and 96 TRY. The bid side looks deep. When the sell order at 100 TRY fills, all four buy orders are cancelled at once. Then the cycle starts again.

**Trace in the data:**
- **Several `OrderAccepted`** from one account, on the same side and at consecutive prices, within a few milliseconds
- `TradeExecuted` on the other side
- Then **bulk `OrderCancelled`** events for the layers: within a short time, from the same account, on the same side
- Since the engine has no order modification, shifting a layer with the price also shows up as a cancel plus a new order. This raises the cancel count further.

**Features:** In addition to the spoofing features:
- **Number of price levels on the same side occupied at the same time within the window**
- **Bulk cancel:** Several cancels from the same account on the same side within, say, 100 ms
- **Share of one side's total depth:** What share of the total quantity in the best N levels belongs to the account's orders?
- **Cycle regularity:** place, trade on the other side, bulk cancel; then repeat

**Innocent behaviour it is confused with.** Market makers also place orders on several levels and update them all together when the price changes. The difference is again in symmetry and cancel timing. A market maker keeps layers on **both sides** and updates its orders in response to **price movement**. An account doing layering keeps its layers on **one side** and cancels them **after its own trade**.

**For the simulation (B2):** The number of layers, the step between levels, the total size and the cycle length should be randomised. A good candidate for the generalisation test in B4: can a model that saw only single-level spoofing in training catch multi-level layering in testing?

---

## 6. Pump & dump

**Definition.** A group accumulates an asset cheaply ("accumulation"). It raises the price artificially ("pump"), in reality usually with misleading news, social media, or Telegram and WhatsApp groups. Then it sells at the higher price to investors who followed ("dump"). The information side falls under Capital Markets Law 107/2, the trading side under 107/1.

**How it works here.** With no information channel, we can simulate only the trading side:
1. **Accumulation:** Group accounts buy quietly with small limit orders.
2. **Pump:** Group accounts make **aggressive buys** in quick succession (MARKET orders or LIMIT orders that cross the spread) and push the price up. Momentum traders see the rise and join in.
3. **Dump:** Group accounts sell what they accumulated to the momentum buyers. The price falls back.

**Trace in the data:**
- **Accumulation phase:** The group accounts' positions grow quietly. On its own this phase is hard to tell apart from innocent accumulation.
- **Pump phase:** In `TradeExecuted` events the **taker side = BUY** and the takers are concentrated in a few accounts. The price rises noticeably within a short time. Note: the rise is sustained not only by the group but also by innocent accounts following it.
- **Dump phase:** The same accounts **turn into net sellers**, and their counterparties are largely the accounts that bought during the pump. The price falls.
- **P&L asymmetry:** The group ends in profit; late joiners end at a loss.

**Features:**
- **Price-movement windows:** Price change before and after the account's aggressive buys
- **Taker concentration:** What share of the price-raising aggressive buy volume comes from a few accounts?
- **Position reversal:** The account's net position flipping from buyer to seller within a short time
- **Realised P&L per window and its timing:** Are the sales close to the peak?
- **Coordination:** Several accounts trading aggressively on the same side in the same window. In the graph they show up as accounts moving together.

**Innocent behaviour it is confused with.**
- **Large investor:** A large buyer building a position also pushes the price up. The difference is that a large investor **does not turn into a seller shortly after**.
- **Momentum trader:** Joins the rise and sells in the fall, but **follows** the price rather than **starting** the move.

A single moment is not enough to identify pump & dump; it takes **the whole sequence of accumulation, pump and dump**. So it needs a longer window than the other types.

**For the simulation (B2):**
- Group size, accumulation length, pump speed and dump length should be randomised.
- **Momentum traders are required.** Without them there is no buyer to dump on and the scenario is not realistic.
- In PLAN.md this type is optional. If time is short, it is the one added last.

---

## 7. Summary: which feature catches what

| Feature (account × window) | Wash | Spoofing | Layering | Pump & dump | Innocent behaviour most confused with |
|---|:-:|:-:|:-:|:-:|---|
| Cancel ratio | | ● | ● | | Market maker |
| Order lifetime (especially large orders) | ○ | ● | ● | | Market maker |
| Size / level depth | | ● | ● | | Large investor |
| Occupied levels on the same side | | | ● | | Market maker (but two-sided) |
| Bulk cancel | | ○ | ● | | Market maker |
| Side asymmetry (cancels on one side, trades on the other) | | ● | ● | | — |
| Counterparty concentration | ● | | | ○ | Two market makers |
| Net position / volume | ● | | | ○ | Market maker |
| `SELF_TRADE_PREVENTION` cancels | ● | | | | — |
| Price impact (before/after) | ○ | ● | ● | ● | Momentum trader |
| Taker concentration + position reversal | | | | ● | Large investor |
| Graph: cycles, reciprocity, moving together | ● | | | ● | — |

● strong signal, ○ supporting signal

What the table shows: the **market maker** is confused with three of the four types. It is the hardest and most instructive case for the model. The error analysis in B4 should focus on it.

---

## 8. Implications for B2 and B3

1. **Label unit: account × time window.** Labelling a single order as "manipulative" makes little sense. A spoofer's small order is innocent on its own; the pattern shows only in the sequence. The ground-truth labels are written to a separate file together with the `clientOrderId` and do **not** go to Kafka. The Python side joins them with the engine's events on `(accountId, clientOrderId)` (decision 13).
2. **The window length differs by type.** Spoofing and layering happen within seconds or minutes. Wash trading lasts minutes or hours. Pump & dump is longer still. Several window lengths (for example 1, 5 and 30 minutes) should be used at the same time.
3. **Innocent but similar accounts are required.** Without market makers, large investors and momentum traders in the simulation, the model learns a simple rule like "cancels a lot = manipulator". In reality that rule produces the most false alerts. (PLAN.md, critical point 6)
4. **Random parameters, unseen variants in testing.** For example, only 2-account wash rings and single-level spoofing in training; 4-account rings and layering in testing. This is the basis of the generalisation test in B4.
5. **No data leakage.** Training, validation and test data come from different simulated "days". Windows of the same day are never split across sets. (PLAN.md, critical point 7)
6. **Evaluation: PR-AUC, recall per type, and alerts per day.** Manipulators are a minority, so accuracy is misleading. (PLAN.md, critical point 8)
7. **The explanation (B5) must match the features.** The features in this note should translate directly into reasons a person can read. For example: "This account placed 40 buy orders in 5 minutes and cancelled 95% of them without execution. In the same period it made 12 trades on the sell side."

---

## Sources

The SPK (Capital Markets Board of Türkiye) pages are in Turkish.

- SPK, [Market fraud (manipulation) in capital markets](https://www.spk.gov.tr/yatirimcilar/sermaye-piyasasinda-piyasa-dolandiriciligi-manipulasyon)
- SPK, [Transaction-based market fraud](https://spk.gov.tr/yatirimcilar/sermaye-piyasasinda-piyasa-dolandiriciligi-manipulasyon/islem-bazli-piyasa-dolandiriciligi)
- SPK, [Information-based market fraud](https://spk.gov.tr/yatirimcilar/sermaye-piyasasinda-piyasa-dolandiriciligi-manipulasyon/bilgi-bazli-piyasa-dolandiriciligi)
- Regulation (EU) No 596/2014 (MAR), [Annex I: indicators of manipulation](https://legislation.gov.uk/eur/2014/596/annex/I/2014-04-16) (the UK copy; for the current EU text see EUR-Lex)
- Commission Delegated Regulation (EU) 2016/522, [EUR-Lex](https://eur-lex.europa.eu/eli/reg/2016/522/oj): example practices for the Annex I indicators
- Milbank, ["Spoofing" in Financial Markets](https://clsbluesky.law.columbia.edu/2015/12/02/milbank-discusses-spoofing-in-financial-markets/) (CLS Blue Sky Blog): the Dodd-Frank definition and the Sarao case
- Cleary Gottlieb, [Federal Spoofing Conviction](https://clsbluesky.law.columbia.edu/2017/08/16/cleary-gottlieb-discusses-federal-spoofing-conviction/) (CLS Blue Sky Blog): the Coscia case
