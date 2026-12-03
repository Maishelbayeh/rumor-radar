# Rumor Radar — تقرير الشغل لحد هلأ

> آخر تحديث: `2026-12-03`
> هاد الملف بيشرح: شو عملنا، بأي ترتيب، ليش، شو الـ pipeline، شو تأكدنا إنه شغّال (وبأي رقم)، وشو لسا ناقص.

---

## 0. الخلاصة بسطرين

- الداتا بتمشي **stream حقيقي**: `replayer` → `Kafka` → `Spark Q1` → `MongoDB`. وكل post بيطلع معه أقرب إشاعة مكذّبة ونسبة التشابه.
- **Q2** (الـ windows والـ alerts) شغّال وصحيح، بس **لسا بطيء** على `300 posts/s`. هاد اللي كنا عم نفحصه لما وقفنا.

### وين وصلنا بالخطة

| # | المهمة | الحالة |
|---|---|---|
| 1 | Git repo + ترتيب المجلدات | ✅ محلياً (18 commit) — ⚠️ **لسا مش على GitHub** |
| 2 | `docker-compose.yml` (Kafka + MongoDB) | ✅ |
| 3 | مشروع `sbt` (Scala + Spark) | ✅ |
| 4 | تنزيل الداتا + sample | ✅ |
| 5 | الـ replayer بـ Python | ✅ |
| 6 | Q1 skeleton (Kafka → console/Mongo) | ✅ |
| 7 | MinHash LSH على claims تبعت AraFacts | ✅ |
| 8 | Q2: windows + HLL + alerts | 🟡 شغّال وصحيح، بس بطيء. **مش معمول له commit** |
| 9 | فيديو الـ progress check (`12 Dec`) | ⏳ كل إشي جاهز لتسجيله |
| 10 | Bloom filter | ⏳ |
| 11 | Logistic regression (MLlib) | ⏳ |
| 12 | Evaluation (LSH/HLL/Bloom + throughput) | ⏳ (في `MatchBench` كبداية) |
| 13 | Spark SQL batch queries | ⏳ |
| 14 | Streamlit dashboard | ⏳ |
| 15–16 | Paper + فيديو نهائي | ⏳ |

---

## 1. الفكرة

بالأزمات، في إشاعات بتنتشر على السوشال ميديا العربي **حتى بعد** ما منصّات التحقق (Misbar، Fatabyyano، AFP...) كذّبتها، وكثير مرات بصياغة جديدة.

النظام بيجاوب على 3 أسئلة:
1. هل هاد الـ post **بيعيد** إشاعة مكذّبة قبل؟ (MinHash LSH) ✅ مبني
2. إذا لا، هل **شكله** إشاعة جديدة؟ (Logistic Regression) ⏳ لسا
3. أي إشاعات عم **تنتشر أسرع** هلأ؟ (Q2: windows + HyperLogLog) 🟡 مبني، بطيء

---

## 2. الـ Pipeline

```
 ┌──────────────────────┐
 │ producer/replayer.py │  "السيرفر": بيبعث tweets من ArCOV19 كأنها posts جديدة
 │  rate 50..2000 /s    │  + shares + late posts + burst (إشاعة معاد صياغتها)
 └─────────┬────────────┘
           │ JSON, key = author_id
           ▼
 ┌──────────────────────┐
 │ Kafka topic "posts"  │  6 partitions — بيحفظ الرسائل بالترتيب حتى لو Spark طافي
 └─────────┬────────────┘
           │  (كل query بتقرأ لحالها، ولها checkpoint لحالها)
     ┌─────┴──────────────────────────────┐
     ▼                                    ▼
 ┌─────────────────────────┐   ┌──────────────────────────────────┐
 │ Q1Ingest (كل 2 ثانية)   │   │ Q2Windows (كل 5 ثواني) — STATEFUL │
 │ parse JSON              │   │ نفس الـ matching                  │
 │ normalize النص العربي   │   │ window 10 min / slide 1 min      │
 │ LSH match → أقرب claim  │   │ watermark 5 min                  │
 │                         │   │ count + approx_count_distinct    │
 └─────────┬───────────────┘   └────────┬─────────────┬───────────┘
           ▼                            ▼             ▼
   MongoDB "posts"            MongoDB "claim_windows"  Kafka "alerts"
                                                       + MongoDB "alerts"
           ▲
   MongoDB "claims"  ← BuildClaimIndex (batch، مرة وحدة) بيبني الـ LSH index من AraFacts
```

**شو مبني من هاد:** كل اللي بالرسمة. **شو لسا مش مبني:** Bloom filter (جوّا Q1)، الـ LR model (جوّا Q1)، الـ dashboard، الـ batch queries.

### الملفات

| ملف | شو بيعمل |
|---|---|
| `docker-compose.yml` | بيشغّل Kafka + MongoDB، وبيعمل الـ topics والـ indexes |
| `infra/mongo-init.js` | بيعمل الـ collections + index على `(claim_id, window_start)` |
| `data/download_data.sh` | بينزّل الداتا كاملة لـ `data/raw/` |
| `producer/replayer.py` | الـ "سيرفر" اللي بيبعث posts لـ Kafka |
| `spark/.../ArabicText.scala` | الـ normalize للنص العربي (نفس الدالة للـ posts والـ claims) |
| `spark/.../ClaimMatcher.scala` | الـ MinHash LSH: الـ tokens، الـ bands، المطابقة |
| `spark/.../BuildClaimIndex.scala` | batch: بيبني الـ index من AraFacts |
| `spark/.../Common.scala` | 🟡 أشياء مشتركة: قراءة Kafka، الـ parsing، الـ listener |
| `spark/.../Q1Ingest.scala` | streaming Q1 |
| `spark/.../Q2Windows.scala` | 🟡 streaming Q2 (stateful) |
| `spark/.../RunAll.scala` | 🟡 بيشغّل Q1 + Q2 مع بعض |
| `spark/.../MatchBench.scala` | 🟡 benchmark: قديش بتكلّف كل خطوة بالمطابقة |
| `evaluation/check_matches.js` | فحص المطابقات اللي انحفظت بـ MongoDB |

🟡 = موجود على الجهاز بس **مش معمول له commit** لسا.

---

## 3. الأدوات والإصدارات

| أداة | إصدار | ليش |
|---|---|---|
| Spark | `3.4.1` (Scala `2.12.17`) | هاد اللي منزّل على جهازك بـ `D:\spark-env` |
| Java | `17` | منزّل عندك |
| sbt | `1.9.9` | منزّل عندك |
| Kafka | `apache/kafka:3.7.0` بـ Docker | KRaft mode، يعني بدون ZooKeeper، أبسط |
| MongoDB | `mongo:7.0` بـ Docker على بورت **`27018`** | `27017` ماسكه MongoDB ثاني منزّل على Windows عندك |
| Python | `3.12` + `confluent-kafka` | للـ replayer، بـ `.venv/` |
| Mongo Spark Connector | `10.3.0` | الـ brief بيطلبه |

---

## 4. شو عملنا، خطوة خطوة

### Task 4 — الداتا

| Dataset | شو فيه | شو بنستعمله فيه |
|---|---|---|
| **AraFacts** | `6,222` claim من 5 منصّات تحقق، كل واحد معه label (False / Partly-false / True ...) ورابط التكذيب | الإشاعات "المعروفة" اللي الـ LSH بيطابق عليها |
| **ArCOV19-Rumors** | `138` claim عن COVID، و **`9,414` tweet** عربي مربوطة فيهم | الـ replayer بيبعثها كأنها posts، وبعدين training للـ LR |

**تأكدنا:** الـ tweets فيها **النص الحقيقي** (مش بس IDs)، فما بنحتاج Twitter API. وانحلّت مشكلتين بالـ download script:
- على Windows، Python بيطبع `\r\n` والـ `\r` كان يخرب الـ URLs
- GitLab بيرجّع `429` إذا بعثنا طلبات كثير. الحل: `--retry`، ونتخطى الملفات اللي نزلت

✅ نزلت كلها: `138 / 138` ملف = `9,414` tweet.

---

### Task 1–3 — الـ repo + Docker + sbt

- **Kafka:** topic `posts` فيه **6 partitions**، والـ key هو `author_id`
  - **ليش `author_id`؟** كل posts نفس الحساب بتروح على نفس الـ partition، فبيضل ترتيبها محفوظ. وعنا آلاف الحسابات، فالحمل بيتوزّع على الـ 6
- **MongoDB:** فيه index على `claim_windows (claim_id, window_start)`، لأنه الـ dashboard رح يسأل "شو منحنى انتشار الإشاعة X؟"
- **sbt:** `DataCheck` برنامج صغير بيقرأ عيّنة AraFacts بـ Spark SQL، بس عشان نتأكد إنه كل إشي بيشتغل

✅ **تأكدنا:**
```
docker logs rr-kafka-init   →  Topic: posts  PartitionCount: 6
DataCheck                   →  Rows: 50 | False 25 | Partly-false 23 | True 2
```

---

### Task 5 — الـ Replayer (السيرفر)

**شو بيبعث:** كل رسالة JSON:
```json
{"post_id": "6b0ddde3-3", "author_id": "acc_03798", "text": "...", "event_time": "2026-11-30T20:34:43.123Z",
 "type": "post", "orig_post_id": null, "sent_at_ms": 1796070883123,
 "truth": {"dataset": "arcov19", "claim": "claim021", "label": "Other"}}
```

| حقل | ليش |
|---|---|
| `author_id` | ArCOV19 **ما فيها** حسابات، فعملنا 5,000 حساب وهمي. قليل منهم بينشروا كثير، وأغلبهم قليل (Zipf)، زي السوشال ميديا الحقيقية |
| `event_time` | وقت "النشر". 5% من الرسائل بنرجّعها 1–4 دقايق لورا (late)، عشان نفحص الـ watermark |
| `type` | `post` عادي، أو `share` (حساب ثاني بيعيد نشر post)، أو `burst` |
| `sent_at_ms` | لحظة الإرسال، عشان نقيس الـ latency |
| `truth` | الجواب الصحيح. **بس للـ evaluation**، والـ pipeline ما بيقرأه |

**أوامر وهو شغّال** (بالـ terminal، أو بتنضاف على `producer/control.txt`، وهيك الـ dashboard بيتحكم فيه بعدين):
```
rate 1000        → غيّر السرعة
interval 2       → كل 2 ثانية دفعة وحدة (شكل "سيرفر بيبعث كل شوي")
burst 300        → 300 نسخة معاد صياغتها من إشاعة وحدة، من 300 حساب مختلف، خلال 30 ثانية
late 0.3         → نسبة الرسائل المتأخرة
latemax 420      → أقصى تأخير بالثواني (🟡 جديد، مش معمول له commit)
stats | quit
```

**كيف الـ burst بيعيد الصياغة؟** بيضيف `عاجل:` أو `انتشر خبر أن`، بيشيل كلمة، بيبدّل كلمتين، بيغيّر `أ→ا` و `ة→ه`. مثال:
```
الأصل:  هذا الفيديو لمسلحين أويغور شاركوا في العملية العسكرية شمال شرق سوريا
burst:  يقولون إن هذا الفيديو سلحين اويغور شاركوا في شمال العمليه شرق سوريا #عاجل
```

✅ **تأكدنا:**
- انبعث `11,808` رسالة، وصل لـ Kafka `11,808`، **ضاع 0**
- كل حساب رسائله كلها على **نفس** الـ partition (فحصنا 3,277 حساب)
- لما غيّرنا السرعة `200 → 1000`، الـ delivered صار ~`1000/s` فوراً
- 5.3% من الرسائل كانت late (الهدف 5%)

---

### Task 6 — Q1: هل هو فعلاً stream؟

إنتِ طلبتي نتأكد إنه الداتا **stream حقيقي**، فبنينا الإثبات جوّا الكود. بعد كل micro-batch، Spark بيطبع:
```
>>> batch 21 | rows 200 | in 100.0 rows/s | processed 185.9 rows/s | offsets p0=10603 p1=14989 ...
```

✅ **4 أدلة إنه stream:**

| التجربة | النتيجة |
|---|---|
| غيّرنا الـ replayer `100 → 1000/s` وهو شغّال | الـ batch (كل 2 ثانية) كبر من **200** لـ **2000** row فوراً |
| الـ server بيبعث 200 post كل 2 ثانية (`--interval 2`) | كل tick صار batch واحد عند Spark فيه **200** row بالضبط |
| عدّينا | انبعث `16,482` = انقرأ `16,482`، وانقرأ `4,057` = انكتب على MongoDB `4,057` |
| طفّينا Spark وبعدين رجّعناه | كمّل من آخر offset محفوظ بالـ checkpoint، ووصله `15,773` رسالة كانت مستنية بـ Kafka |

**الـ normalize للنص العربي** (`ArabicText.scala`):
```
NFKC (ﺳﻴﺪﺓ → سيدة) → أرقام هندية ١٠٠ → 100 → شيل الروابط و @mentions → شيل التشكيل والتطويل
→ أ إ آ → ا ، ة → ه ، ى → ي ، ؤ → و ، ئ → ي → شيل الرموز والإيموجي → كوروووونا → كورونا
```
مثال: `العدوى` → `العدوي`، `صحّة` → `صحه`.

**مشكلة كبيرة لقيناها:** Spark كان "يكتب" على MongoDB وما في ولا error، بس الـ collection فاضية. والسبب إنه جهازك عليه **MongoDB كـ Windows service** ماسك `127.0.0.1:27017`، فكان يكتب عليه. الحل: نقلنا الـ Docker MongoDB لـ **`27018`**، ومسحنا database الاختبار من الـ MongoDB تبعك (الـ databases الثانية تبعتك ما لمسناها).

وكمان بطّلنا نستعمل الـ streaming sink تبع Mongo، وصرنا نستعمل **`foreachBatch`**:
- كل micro-batch بينكتب كـ batch عادي، فإذا صار خطأ بيبيّن
- `_id = post_id`، يعني إذا batch انعاد بعد crash ما بيصير تكرار

---

### Task 7 — MinHash LSH (المطابقة مع الإشاعات المعروفة)

**الفكرة:** بدل ما نقارن كل post مع الـ 6,222 claim (غالي)، بنعطي كل نص "بصمة" من 80 رقم. النصوص المتشابهة بتطلع بصماتها متشابهة.

**الخطوات:**
1. **النص → مجموعة كلمات:** بعد الـ normalize، بنشيل الكلمات الشائعة (`في`، `من`، `علي`...) والكلمات اللي حرف واحد
   ```
   "انتشر خبر ان الصين تقتل المصابين" → [انتشر, خبر, الصين, تقتل, المصابين]
   ```
2. **80 MinHash** (بـ `MinHashLSH` تبع Spark) → **20 band، كل band فيه 4 أرقام**
3. **candidate:** إذا post و claim تطابقوا بـ **band واحد على الأقل** (الـ 4 أرقام كلهم متساويين)
4. **على الـ candidates بس:** بنحسب Jaccard الحقيقي `|A ∩ B| / |A ∪ B|`، ومنختار الأعلى
5. `matched = true` إذا `similarity >= 0.5`

**ليش `b = 20, r = 4`؟** احتمال إنه post يصير candidate هو `1 - (1 - J⁴)²⁰`:

| Jaccard الحقيقي | احتمال يصير candidate |
|---|---|
| 0.3 | ~15% |
| **0.47** ← الـ threshold `(1/20)^(1/4)` | ~63% |
| 0.5 | ~73% |
| 0.7 | ~99.6% |

**ليش عملنا الـ banding بإيدنا؟** `MinHashLSH` تبع Spark بيعمل **OR بس** (يعني `r = 1`)، وما بيدعم `r = 4`. فبنستعمله عشان يحسب الـ 80 hash بس، والتجميع لـ bands بنعمله نحن. هيك الـ threshold بيضل **0.47** زي ما كاتبين بالـ proposal.

**تطوير السرعة:**

| النسخة | كيف | السرعة |
|---|---|---|
| الأولى | joins بين الـ posts وجدول الـ bands (124K row) | ~140 post/s ❌ |
| الحالية | الـ index (6K claim) بيتحوّل لـ `Map` وبينبعث لكل executor كـ **broadcast**. ما في shuffle | ~1,000–1,500 post/s ✅ |

✅ **تأكدنا:**

| الفحص | النتيجة |
|---|---|
| كل claim لازم يلاقي حاله | **6,222 / 6,222** |
| posts الـ burst انطابقت على الـ claim الصح | **400 / 400**، متوسط similarity 0.80، أقل وحدة 0.55 |
| tweets حقيقية من ArCOV19 انطابقت على claims من AraFacts | **187** tweet (115 نص مختلف). **فحصناهم بعيننا وكلهم صح** |
| claims متشابهة بين منصّتين مختلفتين | **152 زوج** (نفس الإشاعة، أكثر من مصدر كذّبها) |

مثال من الداتا الحقيقية (مصدرين مستقلين، والنظام ربطهم لحاله):
```
POST  (ArCOV19):  الصين تعلن الحرب النوويه علي امريكا وتتوعد بمسح واشنطن ...
CLAIM (AraFacts): الصين تُعلن الحرب النووية على أميركا ... (MIS_166, False)    similarity 0.74
```

**مشاكل بالداتا لقيناها وحلّيناها:**
- claim `MIS_2160` شكله عربي بس مكتوب بحروف "presentation forms" (`ﺳﻴﺪﺓ`)، وكان ينمسح كله. الحل: **NFKC**
- الأرقام الهندية (`١٠٠`) كانت تنحذف، وصارت تتحول لـ `100`

**⚠️ قيد لازم تعرفيه:** Jaccard بيظلم الـ posts **الطويلة**. الـ claim بالوسط فيه **11** كلمة، والـ tweet **29**. يعني tweet فيه الـ claim كامل + كلام زيادة ممكن ياخد ~0.38 ويطلع تحت الـ threshold. بنقيسه بـ task 12، وبنذكره بالـ paper.

---

### Task 8 — Q2: مين عم ينتشر أسرع؟ 🟡

**الإعدادات وليش** (الـ paper لازم يذكرهم):

| إعداد | القيمة | ليش |
|---|---|---|
| source | Kafka `posts` مباشرة | الـ brief بيطلب query **stateful بتقرأ من Kafka** |
| window | 10 دقايق | الـ burst بيطول دقايق |
| slide | 1 دقيقة | رقم جديد كل دقيقة، كفاية للمحرر |
| watermark | 5 دقايق | الـ replayer بيأخّر رسائل لحد 4 دقايق. الأقدم من 5 دقايق بترتمى، وهيك Spark بيقدر يمسح الـ windows القديمة من الذاكرة |
| aggregation | `count(*)` + `approx_count_distinct(author_id, 0.02)` | HyperLogLog لعدد الحسابات المختلفة |
| output mode | `update` | الـ dashboard بده الرقم **الحالي** للـ window المفتوحة، مش بس لما تسكّر |
| sink | `foreachBatch` → MongoDB `claim_windows` (upsert بـ `_id = claim_id\|window_start`) | ما في upsert للـ aggregates بالـ streaming sink |
| alert | `accounts >= threshold` → Kafka `alerts` + MongoDB `alerts` | |

**HyperLogLog، كيف Spark بيطبّق الـ 2%:**
```
rsd = 0.02  →  p = ceil(2 · log2(1.106 / 0.02)) = ceil(11.58) = 12  →  m = 2^12 = 4096 register
الخطأ الفعلي = 1.04 / √4096 = 1.6%
```
بالـ proposal كتبنا `m ≈ 2,704` (`1.04/√m = 0.02`). Spark بيقرّب لأقرب **قوة 2**، فبيطلع `4096`. هاي النقطة لازم تنذكر بالـ paper.

**الـ alert بيطلع مرة وحدة بس لكل burst:** الـ burst الواحد داخل بـ 10 windows متداخلة (لأنه الـ slide دقيقة والـ window عشرة)، فالـ claim ما بيعمل alert ثاني إلا إذا الـ window الجديدة بتبلّش بعد الأولى بـ 10 دقايق على الأقل.

**الـ threshold بيتغيّر وهو شغّال:** Q2 بيقرأه من MongoDB `settings` بكل batch. والـ dashboard رح يكون فيه slider إله، وهاد "control بيغيّر شو النظام بيعمل" زي ما بيطلب الـ brief. هلأ بتغيّريه هيك:
```
docker exec -i rr-mongodb mongosh rumor_radar --eval 'db.settings.updateOne({_id:"alerts"},{$set:{alert_accounts:150}},{upsert:true})'
```

✅ **تأكدنا (صحة):**

| الفحص | النتيجة |
|---|---|
| الـ burst بيطلع alert | ✅ `!!! ALERT claim AFP_955: 90 distinct accounts` |
| الـ alert بيطلع **مرة وحدة** | ✅ وحدة بس، مع إنه الـ burst داخل بـ 10 windows |
| انكتب على Kafka `alerts` و MongoDB `alerts` | ✅ الاثنين |
| غيّرنا الـ threshold `50 → 150` وهو شغّال | ✅ طلع alert للـ burst بس (207 حساب)، وما طلع ولا alert غلط |
| الـ watermark بيرمي الرسائل المتأخرة أكثر من 5 دقايق | ✅ `dropped late 15, 4, 25, 15` (لما خلّينا 30% late لحد 10 دقايق) |
| HyperLogLog تقريبي | ✅ مثال حلو: `accounts = 265` و `posts = 264`، يعني قدّر حساب **زيادة** واحد (~0.4% خطأ) |

❌ **مشكلة 1، alerts غلط من الحركة العادية:**
الـ replayer **بيلفّ** على نفس الـ 9,414 tweet من جديد. على `300/s` بيلفّ كل ~30 ثانية، فبالـ window تبعت 10 دقايق نفس الإشاعة بتتكرر ~20 مرة. أعلى claim عادي وصل:
- **27** حساب على `100/s`
- **> 50** على `300/s`

يعني الـ threshold الثابت لازم يتناسب مع السرعة. هاد **artifact** من إعادة تشغيل الداتا (مش مشكلة بالنظام)، وحلّه إنه الـ threshold قابل للتغيير.

❌ **مشكلة 2، البطء (لسا مش محلولة):**
على `300/s`، batches تبعت Q2 بتاخد **5–10 ثواني** (وأول batch 15–25 ثانية)، والـ trigger كل 5 ثواني، يعني Q2 **متأخر عن الـ stream**. ولما Q1 و Q2 شغّالين مع بعض، Q1 كمان صار 4–14 ثانية.

**شو فحصنا لحد هلأ:**

| فرضية | شو جرّبنا | النتيجة |
|---|---|---|
| ملفات الـ state على الديسك بطيئة | نزّلنا الـ shuffle partitions `6 → 2` | ✅ **ساعد:** `state commit` نزل `3.5 s → 0.6 s`، و `state update` من 4–7 s لأقل من ثانية |
| الـ UDF تبع المطابقة بينحسب 3 مرات | `asNondeterministic` | ❌ ما فرق، فرجّعناه |
| الـ broadcast Map بينفك من جديد كل batch | خلّيناه محفوظ بـ reference قوي بكل JVM (`Pinned`) | ❌ ما فرق |
| المطابقة نفسها غالية | `MatchBench` على 9,414 tweet | ❌ **مش هي:** ~0.2 ms لكل post، يعني ~5,000 post/s |

**شو لقينا:** بكل batch، كل task **بيضل شغّال ~2.4 ثانية، بس الـ CPU الحقيقي 0.3–0.5 ثانية**. يعني ~2 ثانية **انتظار** بكل task. أخذنا thread dumps، ولقينا الـ tasks واقفة على: قراءة Kafka من الشبكة (`Selector.select`)، الـ regex، وإنشاء loggers (`log4j StackLocator`). **لسا ما حسمنا السبب.**

---

## 5. ملخص: شو تأكدنا إنه شغّال

| الإشي | شغّال؟ | الدليل |
|---|---|---|
| Kafka: `posts` بـ 6 partitions، key = `author_id` | ✅ | `kafka-init` log + كل حساب بـ partition واحد |
| الـ replayer بيبعث بدون ما يضيّع | ✅ | `11,808 / 11,808` |
| تغيير السرعة وهو شغّال | ✅ | `200 → 1000/s` |
| Q1 stream حقيقي | ✅ | 4 أدلة (فوق) |
| Q1 → MongoDB بدون تكرار | ✅ | `4,057 = 4,057` |
| استرجاع بعد crash (checkpoint) | ✅ | `15,773` رسالة رجعت |
| LSH مطابقة صحيحة | ✅ | `6222/6222` + `400/400` + `187` tweet حقيقي |
| Q1 بيلحق على `1000/s` لحاله | ✅ | batches 1.1–1.8 s (console) |
| Q2 windows + HLL + watermark + alerts | ✅ صحيح | فوق |
| تغيير الـ alert threshold وهو شغّال | ✅ | `50 → 150` |
| Q2 بيلحق على `300/s` | ❌ | batches 5–10 s، والـ trigger 5 s |
| Q1 + Q2 مع بعض بيلحقوا | ❌ | Q1 صار 4–14 s |
| Latency حقيقي (مش أول batch) | ⚠️ ما انقاس صح | بـ task 12 |
| Bloom filter، LR، dashboard | ⏳ مش مبنيين | — |

---

## 6. شو لسا معلّق (لازم تعرفيه)

1. **الـ repo مش على GitHub.** لازم تعملي repo عام (public) اسمه `rumor-radar` على github.com، وبعدين:
   ```
   git remote add origin https://github.com/<username>/rumor-radar.git
   git push -u origin main
   ```
2. **شغل Q2 مش معمول له commit.** الملفات: `Common.scala`، `Q2Windows.scala`، `RunAll.scala`، `MatchBench.scala`، وتعديلات على `Q1Ingest.scala`، `ClaimMatcher.scala`، `replayer.py`. هي شغّالة وانفحصت (صحة)، بس وقفت قبل الـ commit لأني كنت بنص فحص البطء.
   - `Pinned` (بـ `ClaimMatcher`) ما ساعد، ولازم نقرر: بنشيله ولا بنخليه
3. **بطء Q2.** الخطوات الجاية للفحص:
   - نقيس قراءة Kafka **لحالها** (بدون matching ولا aggregation)
   - نجرّب `kafka` على `127.0.0.1` بدل `localhost`
   - نشوف مين عم يعمل loggers جديدة بكل row
   - إذا ما نفع: Q1 بيكتب الـ matches على topic جديد، وQ2 بيقرأ منه، وهيك المطابقة بتنعمل **مرة وحدة** بدل مرتين
4. **أول batch دايماً بطيء (10–25 s)** بسبب الـ JVM warm-up، فلازم نتجاهله بقياسات الـ latency.

---

## 7. كيف تشغّلي كل إشي من الصفر

```bash
# 1) الداتا
bash data/download_data.sh

# 2) Kafka + MongoDB
docker compose up -d
docker logs rr-kafka-init                       # لازم يطلع PartitionCount: 6

# 3) Python
python -m venv .venv
.venv/Scripts/pip install -r producer/requirements.txt

# 4) الـ LSH index (مرة وحدة، ~25 ثانية)
cd spark
sbt "runMain rumorradar.BuildClaimIndex"         # لازم: self-match: 6222 / 6222

# 5) الـ stream (terminal 1)
sbt "runMain rumorradar.Q1Ingest sink=console"   # أو sink=mongo
#    أو Q2 لحاله:     sbt "runMain rumorradar.Q2Windows alertAccounts=50"
#    أو الاثنين:      sbt "runMain rumorradar.RunAll"

# 6) السيرفر (terminal 2، من مجلد الـ repo)
.venv/Scripts/python producer/replayer.py --rate 100 --interval 2
#    وهو شغّال:  burst 300  |  rate 500  |  stats

# 7) فحص النتائج
docker exec -i rr-mongodb mongosh rumor_radar --quiet < evaluation/check_matches.js
```

⚠️ إذا الـ replayer طبع `Connect to ... failed`: Docker Desktop طافي. شغّليه وبعدين `docker compose up -d`.

### فيديو الـ progress check (`12 Dec`، ≤ 3 دقايق)
المطلوب: "records ماشية من Kafka لـ Spark streaming query شغّالة". جاهز هلأ:
1. terminal 1: `sbt "runMain rumorradar.Q1Ingest sink=console"`
2. terminal 2: `replayer.py --rate 100 --interval 2`. فرجي `tick: sent 200 posts` و `batch ... rows 200` جنب بعض
3. اكتبي `rate 1000`، والـ batch بيصير `2000` row
4. اكتبي `burst 100`، وبتطلع rows فيها `claim_id` و `sim 1.0`

---

## 8. أسئلة متوقعة بالـ demo، وأجوبتها

| السؤال | الجواب |
|---|---|
| ليش الـ key هو `author_id`؟ | ترتيب posts كل حساب محفوظ، والحمل بيتوزّع على الـ 6 partitions لأنه عنا آلاف الحسابات |
| من وين جبتي الحسابات؟ | ArCOV19 ما فيها حسابات، فعملنا 5,000 حساب وهمي بتوزيع Zipf |
| كيف بتعرفي إنه stream مش batch؟ | السرعة بتتغيّر وحجم الـ batch بيتغيّر معها، والـ offsets بتتقدّم، والـ checkpoint بيكمّل بعد crash |
| ليش عملتي الـ banding بإيدك؟ | `MinHashLSH` تبع Spark بيعمل OR بس (`r = 1`). احنا بدنا `b = 20, r = 4` → threshold 0.47 |
| ليش broadcast؟ | الـ index صغير (6K claim). نسخة لكل executor، وبدون shuffle، أسرع ~7 مرات من الـ joins |
| embedded ولا referenced؟ | الـ `match` **embedded** جوّا الـ post، لأنه الـ dashboard بيعرضه مع الـ post بنفس الـ query. الـ `claims` **referenced** بـ `claim_id`، لأنه الـ claim الواحد بيتكرر بآلاف الـ posts |
| ليش update mode؟ | الـ dashboard بده الرقم الحالي للـ window المفتوحة |
| ليش watermark 5 دقايق؟ | الرسائل بتتأخر لحد 4 دقايق. أكثر من 5 بنرميها، وهيك الـ state ما بيكبر للأبد |
| ليش `foreachBatch`؟ | upsert بـ `_id`، فما في تكرار بعد crash. والأخطاء بتبيّن (الـ streaming sink تبع Mongo كان يبلعها) |
| الـ HLL بيعطي رقم أكبر من الـ posts؟ | آه، لأنه تقريبي. الخطأ المتوقع 1.6% (`m = 4096`) |
| شو حدود الـ LSH؟ | Jaccard بيظلم الـ posts الطويلة. الـ posts اللي ما بتنطابق بتروح للـ LR model |

---

## 9. الخطوات الجاية

| متى | شو |
|---|---|
| هلأ | نحل بطء Q2 → commit لشغل Q2 → push على GitHub |
| قبل `12 Dec` | فيديو الـ progress check (≤ 3 دقايق) → Slack |
| `13–18 Dec` | Bloom filter، LR model، evaluation (LSH/HLL/Bloom + throughput على 3 سرعات)، batch queries |
| `18–21 Dec` | Streamlit dashboard |
| `21–23 Dec` | Paper (ACM sigconf، 4 صفحات) + فيديو نهائي (≤ 5 دقايق) → Slack قبل `23 Dec 23:59` |
| `26 Dec` | الـ demo المباشر |
