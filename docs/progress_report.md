# Rumor Radar — تقرير الشغل لحد هلأ

> آخر تحديث: `2026-12-03`
> هاد الملف بيشرح: شو عملنا، بأي ترتيب، ليش، شو الـ pipeline، شو تأكدنا إنه شغّال (وبأي رقم)، وشو لسا ناقص.

---

## 0. الخلاصة بسطرين

- الداتا بتمشي **stream حقيقي**: `replayer` → `Kafka` → `Spark Q1` → `MongoDB`. وكل post بيطلع معه أقرب إشاعة مكذّبة ونسبة التشابه.
- **Q2** (الـ windows والـ alerts) شغّال وصحيح، وصار **بيلحق** على `100` و `300 posts/s` (بالتفاصيل بالقسم 4، Task 8). على `1000/s` Q1 لسا بيتأخر لما الاثنين بنفس الـ JVM.

### وين وصلنا بالخطة

| # | المهمة | الحالة |
|---|---|---|
| 1 | Git repo + ترتيب المجلدات | ✅ على GitHub: https://github.com/Maishelbayeh/rumor-radar (public) |
| 2 | `docker-compose.yml` (Kafka + MongoDB) | ✅ |
| 3 | مشروع `sbt` (Scala + Spark) | ✅ |
| 4 | تنزيل الداتا + sample | ✅ |
| 5 | الـ replayer بـ Python | ✅ |
| 6 | Q1 skeleton (Kafka → console/Mongo) | ✅ |
| 7 | MinHash LSH على claims تبعت AraFacts | ✅ |
| 8 | Q2: windows + HLL + alerts | ✅ صحيح، وبيلحق على `300/s` (بيقرأ من topic `matched`) |
| 9 | فيديو الـ progress check (`12 Dec`) | ⏳ السيناريو انفحص، والسكريبت بـ `docs/progress_video_script.md` |
| 10 | Bloom filter | ⏳ |
| 11 | Logistic regression (MLlib) | ✅ v1 (نص بس)، ومربوط بـ Q1: `status` + `rumor_prob` |
| 12 | Evaluation (LSH/HLL/Bloom + throughput) | 🟡 قياس الـ batches على 3 سرعات جاهز (`evaluation/bench_batches.sh`)، والباقي ⏳ |
| 13 | Spark SQL batch queries | ⏳ |
| 14 | Streamlit dashboard | ⏳ |
| 15–16 | Paper + فيديو نهائي | ⏳ |

---

## 1. الفكرة

بالأزمات، في إشاعات بتنتشر على السوشال ميديا العربي **حتى بعد** ما منصّات التحقق (Misbar، Fatabyyano، AFP...) كذّبتها، وكثير مرات بصياغة جديدة.

النظام بيجاوب على 3 أسئلة:
1. هل هاد الـ post **بيعيد** إشاعة مكذّبة قبل؟ (MinHash LSH) ✅ مبني
2. إذا لا، هل **شكله** إشاعة جديدة؟ (Logistic Regression) ✅ v1 مبني
3. أي إشاعات عم **تنتشر أسرع** هلأ؟ (Q2: windows + HyperLogLog) ✅ مبني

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
           ▼
 ┌─────────────────────────┐
 │ Q1Ingest (كل 2 ثانية)   │
 │ parse JSON              │
 │ normalize النص العربي   │
 │ LSH match → أقرب claim  │
 └───┬─────────────────┬───┘
     ▼                 ▼  (بس الـ posts اللي انطابقت)
 MongoDB "posts"   ┌──────────────────────────────────────┐
     ▲             │ Kafka topic "matched"                │  3 partitions، key = claim_id
     │             │ {post_id, claim_id, author_id,       │
     │             │  event_time, similarity, sent_at_ms} │
     │             └─────────┬────────────────────────────┘
     │                       ▼
     │             ┌──────────────────────────────────┐
     │             │ Q2Windows (كل 5 ثواني) — STATEFUL │  ما في matching هون
     │             │ window 10 min / slide 1 min      │
     │             │ watermark 5 min                  │
     │             │ count + approx_count_distinct    │
     │             └────────┬─────────────┬───────────┘
     │                      ▼             ▼
     │      MongoDB "claim_windows"   Kafka "alerts" + MongoDB "alerts"
     │
 MongoDB "claims"  ← BuildClaimIndex (batch، مرة وحدة) بيبني الـ LSH index من AraFacts
```

**ليش topic `matched`؟** قبل، Q1 و Q2 كانوا يطابقوا كل post، يعني الشغل بينعمل مرتين. هلأ Q1 بيطابق مرة وحدة وبيبعث النتيجة. وQ2 لسا **stateful query بتقرأ من Kafka** زي ما بيطلب الـ brief. والـ key هو `claim_id`، فكل posts نفس الإشاعة بتروح على نفس الـ partition.

**شو مبني من هاد:** كل اللي بالرسمة، و الـ LR model جوّا Q1 (بيعطي `rumor_prob` و `status` لكل post). **شو لسا مش مبني:** Bloom filter (جوّا Q1)، الـ dashboard، الـ batch queries.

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
| `spark/.../Common.scala` | أشياء مشتركة: قراءة Kafka (`posts` و `matched`)، الـ parsing، الـ listener، إعدادات السرعة |
| `spark/.../Q1Ingest.scala` | streaming Q1 → MongoDB `posts` + Kafka `matched` |
| `spark/.../Q2Windows.scala` | streaming Q2 (stateful)، بيقرأ `matched` |
| `spark/.../RunAll.scala` | بيشغّل Q1 + Q2 مع بعض |
| `spark/.../MatchBench.scala` | benchmark: قديش بتكلّف كل خطوة بالمطابقة |
| `spark/.../KafkaReadBench.scala` | تشخيص: query بتقرأ Kafka بس وبتعدّ |
| `spark/submit.sh` | بيبني الـ jar وبيشغّل أي job بـ `spark-submit` |
| `evaluation/check_matches.js` | فحص المطابقات اللي انحفظت بـ MongoDB |
| `evaluation/bench_batches.sh` | بيقيس مدة الـ batches تبعت Q1 و Q2 على سرعة معيّنة → `evaluation/results/batches.csv` |
| `docs/progress_video_script.md` | سكريبت فيديو الـ progress check |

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
| source | Kafka `matched` (Q1 بيكتبه) | الـ brief بيطلب query **stateful بتقرأ من Kafka**، والمطابقة بتنعمل مرة وحدة بس (بـ Q1) |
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

⚠️ **ملاحظة عن التكرار بـ `matched`:** إذا Q1 أعاد batch (مثلاً بعد crash)، ممكن نفس الـ post ينبعث على `matched` مرتين.
- الـ `accounts` (HLL) **ما بتتأثر**، لأنه نفس الحساب بينعدّ مرة وحدة
- الـ `posts` (`count(*)`) ممكن تطلع **أعلى شوي**
- والـ alert مبني على `accounts`، فما بيتأثر

✅ **مشكلة 2، البطء (انحلّت على `100` و `300/s`):**
على `300/s`، batches تبعت Q2 كانت تاخد **5–10 ثواني** (وأول batch 15–25 ثانية)، والـ trigger كل 5 ثواني، يعني Q2 كان **متأخر عن الـ stream**. ولما Q1 و Q2 كانوا شغّالين مع بعض، Q1 كمان صار 4–14 ثانية.

**شو فحصنا بالأول:**

| فرضية | شو جرّبنا | النتيجة |
|---|---|---|
| ملفات الـ state على الديسك بطيئة | نزّلنا الـ shuffle partitions `6 → 2` | ✅ **ساعد:** `state commit` نزل `3.5 s → 0.6 s`، و `state update` من 4–7 s لأقل من ثانية |
| الـ UDF تبع المطابقة بينحسب 3 مرات | `asNondeterministic` | ❌ ما فرق، فرجّعناه |
| الـ broadcast Map بينفك من جديد كل batch | خلّيناه محفوظ بـ reference قوي بكل JVM (`Pinned`) | ❌ ما فرق |
| المطابقة نفسها غالية | `MatchBench` على 9,414 tweet | ❌ **مش هي:** ~0.2 ms لكل post، يعني ~5,000 post/s |

**شو لقينا بالأول:** بكل batch، كل task **بيضل شغّال ~2.4 ثانية، بس الـ CPU الحقيقي 0.3–0.5 ثانية**. يعني ~2 ثانية **انتظار** بكل task. أخذنا thread dumps، ولقينا الـ tasks واقفة على: قراءة Kafka من الشبكة (`Selector.select`)، الـ regex، وإنشاء loggers (`log4j StackLocator`).

**الحل، 4 تغييرات** (`2026-12-03`):

| # | التغيير | ليش | الأثر المقاس |
|---|---|---|---|
| 1 | topic `matched`: Q1 بيطابق، وQ2 بيقرأ النتيجة | المطابقة كانت تنعمل مرتين | Q2 صار يقرأ ~40 row بالـ batch بدل ~2000. **بس** الـ batch ضل ~5.5 s، يعني المطابقة **مش** السبب الرئيسي |
| 2 | `FileSystemBasedCheckpointFileManager` | على Windows، كتابة ملفات الـ checkpoint بطريقة Spark العادية (`FileContext`) بطيئة كثير | `walCommit` من ~430 لـ ~20 ms، `commitOffsets` من ~460 لـ ~20 ms، `state commit` من ~1000 لـ ~25 ms، **بكل batch** |
| 3 | `kafka.fetch.max.wait.ms = 10` (الافتراضي 500) | الـ consumer بيبعث طلب مسبق لداتا لسا ما وصلت، والـ broker بيمسكه لحد 0.5 s | query بتقرأ بس: median من 592 لـ 427 ms |
| 4 | `spark-submit` بدل `sbt runMain` | sbt بيضيف طبقة فوق الـ JVM | Q1 و Q2 الاثنين صاروا تحت الـ trigger على `100` و `300/s` |

**التشخيص (الخطوة 5، كل فحص لحاله، على `300/s`):**

| فحص | شو عملنا | النتيجة |
|---|---|---|
| a) برا sbt | `spark-submit` + jar (`spark/submit.sh`). ملاحظة: `fork := true` كان أصلاً مفعّل | ✅ ساعد: Q1 median من 1.9 لـ 1.8 s، Q2 من 4.5 لـ 3.6 s |
| b) `127.0.0.1` بدل `localhost` | `bootstrap=127.0.0.1:9092` | فرق صغير: 1890 → 1445 ms. بس Kafka بيرجّع `localhost` كـ advertised listener، فالاتصال الفعلي ضل على `localhost`. **ما غيّرناه** |
| c) قراءة Kafka لحالها | `KafkaReadBench`: query بتقرأ `posts` وبتعدّ بس | ❗ **لحالها كانت 1.4–1.9 s** لـ 600 row. ومنها لقينا إنه ~0.9 s بتروح على كتابة ملفين checkpoint، فهاد جاب الحل 2 |
| d) loggers جوّا الـ UDFs | بحثنا عن `getLogger` / `Logger` بكل الكود | ✅ ما في ولا وحدة. الـ `log4j StackLocator` اللي بالـ thread dumps جاي من جوّا Spark / `kafka-clients` |
| e) (زيادة) checkpoint FS | 20 × create+rename بـ `FileSystem` | 17 ms للعملية، بينما Spark كان ياخد ~430 ms ← الحل 2 |
| f) (زيادة) Spark UI REST API | مدة كل stage | الـ tasks اللي بتقرأ Kafka كانت تستنى ~0.5 s كل وحدة ← الحل 3 |

**النتيجة: مدة الـ batch (median، بعد ما شلنا أول 3 batches)، Q1 + Q2 مع بعض (`RunAll`)**

| السرعة | Q1 قبل | Q1 بعد | Q2 قبل | Q2 بعد | trigger (Q1 / Q2) |
|---|---|---|---|---|---|
| `100/s` | 2,719 ms | **1,596 ms** ✅ | 7,187 ms | **3,350 ms** ✅ | 2,000 / 5,000 ms |
| `300/s` | 2,408 ms | **1,774 ms** ✅ | 5,410 ms | **3,642 ms** ✅ | 2,000 / 5,000 ms |
| `1000/s` | 3,329 ms | 4,539 ms ❌ | 9,524 ms | **4,877 ms** ✅ | 2,000 / 5,000 ms |

- "قبل" = commit `ab9506a` بـ `sbt`. "بعد" = الـ 4 تغييرات + `spark-submit`
- كل الأرقام بـ `evaluation/results/batches.csv`. سكريبت القياس: `bash evaluation/bench_batches.sh LABEL RATE 90 submit`
- **على `1000/s`، Q1 لسا مش لاحق** لما Q1 و Q2 بنفس الـ JVM. الأرقام بالجدول مش مقياس عادل، لأنه لما Q1 يتأخر الـ batch بيكبر (~6,600 row بدل 2,000). Q1 لحاله (console) كان بيلحق 1000/s بـ 1.1–1.8 s. هاد حدّ لازم ينذكر بالـ paper
- لسا في ~1.5–2 s ثابتة بـ Q2 (الـ state update بالـ HLL: كل state row فيها 4096 register). ما كمّلنا فحصها، لأنه الـ 2 ساعات تبعت التشخيص خلصت

✅ **فحص صحة بعد التغيير:** `burst 200 MIS_755` على `100/s` →
- `200` post انطابقوا بـ MongoDB `posts`
- Q2 عدّ `196` post و `190` حساب بالـ window
- طلع **alert واحد بس**، وانكتب على Kafka `alerts` و MongoDB `alerts`

---

### Task 11 — الـ rumor model (للـ posts اللي ما انطابقت)

**المشكلة:** الـ LSH بيعرف بس الإشاعات اللي بـ AraFacts. إذا طلعت إشاعة **جديدة**، ما بيلاقيها.
**الحل:** `LogisticRegression` (Spark MLlib) بيعطي كل post `rumor_prob`، يعني قديش "شكله" إشاعة.

**الخطوات** (`TrainRumorModel.scala`، batch، بينعمل مرة وحدة):

1. **الداتا:** `9,414` tweet من ArCOV19، كل وحدة مربوطة بـ claim (`claim001`..`claim138`)
   - `rumor = 1` إذا الـ tweet label تبعها `False` (بتنشر معلومة غلط): `1,753`
   - `rumor = 0` إذا `True` أو `Other` (بتقول الحقيقة، أو بتكذّب الإشاعة، أو بتحكي عن الموضوع بس): `7,661`
2. **التقسيم حسب الـ claim، مش حسب الـ tweet:** `100` claim للـ training، و `38` للـ test
   - كل tweets الـ claim الواحد بتكون بنفس الجهة
   - **ليش؟** لو قسمنا حسب الـ tweet، نفس الإشاعة بصياغات مختلفة رح تكون بالـ train والـ test، والنتيجة رح تطلع أحلى من الحقيقة. وشغلة الموديل بـ Q1 هي بالضبط الإشاعات اللي **ما شافها**
3. **الـ features (v1، نص بس):**
   - كلمات `text_norm` → `HashingTF` (65,536) → `IDF`
   - `rm_urgency`: كم كلمة استعجال (`عاجل`، `انشروا`، `حصري`، `تحذير` ...)
   - `rm_has_link`: فيه رابط؟ (`1` / `0`)
   - `rm_excl`: كم `!` (لحد 5)
4. **class weights:** الإشاعات ~15% من الـ training، فكل tweet إشاعة وزنها `5.62`. هيك الموديل ما بيتعلّم يقول "مش إشاعة" دايماً
5. **بينحفظ** بـ `models/rumor_lr` كـ `PipelineModel`

**النتائج على الـ 38 claim اللي ما شافها** (`1,160` tweet، منها `506` إشاعة):

| | قيمة | يعني |
|---|---|---|
| ROC AUC | `0.713` | `0.5` = تخمين عشوائي، `1.0` = مثالي |
| threshold `0.5` | precision `0.749`، recall `0.419`، F1 `0.537` | |
| threshold `0.7` (اللي بنستعمله) | precision `0.771`، recall `0.287`، F1 `0.418` | لما يقول "إشاعة"، صح ~77% من المرات. بس بيلقط ~29% من الإشاعات بس |

- **ليش 0.7؟** الـ `likely_rumor` بيروح لمراجعة إنسان (fact-checker)، فبدنا الـ precision عالي، عشان ما نغرّقه بإنذارات غلط
- **قارنّا** مع موديل بيتدرّب على `True` ضد `False` بس (بدون `Other`): F1 `0.71`. بس الـ test تبعه كمان بدون `Other`، فالرقمين مش قابلين للمقارنة. وبالـ stream أغلب الـ posts `Other`، فاحتفظنا بالأول

**جوّا Q1، لكل post:**

| `status` | الشرط | لوين بيروح |
|---|---|---|
| `known_rumor` | LSH similarity `>= 0.5` مع claim مكذّب | MongoDB `posts` + Kafka `matched` → Q2 |
| `likely_rumor` | ما انطابق، و `rumor_prob >= 0.7` | MongoDB `posts` بس (ما إله `claim_id`، فQ2 ما بيقدر يعدّه لكل claim) |
| `unknown` | غير هيك | MongoDB `posts` بس |

- الـ `rumor_prob` بينكتب بس للـ posts اللي **ما** انطابقت، والـ `known_rumor` بيضل `null`
- الـ threshold بيتغيّر: `likelyRumor=0.7`

**مشكلة سرعة لقيناها وحلّيناها:**
- أول نسخة استعملت `PipelineModel.transform` جوّا الـ stream، فصار Q1 `~7 s` بالـ batch بدل `~1.6`
- الـ Spark UI بيّن إنه كل task كانت تفكّ (deserialize) الموديل (`2 × 65,536` رقم) من جديد، `~0.5 s` لكل task
- **الحل:** نفس فكرة الـ LSH index، `broadcast`. بنطلّع من الموديل أرقام الـ `IDF` والـ `coefficients` والـ `intercept`، وبنبعثهم مرة وحدة. والـ UDF بيحسب:
  ```
  rumor_prob = 1 / (1 + e^-(intercept + Σ coef_i × tfidf_i + coef_urgency × urgency + coef_link × has_link + coef_excl × excl))
  ```
- ✅ فحصنا إنه **نفس الأرقام بالضبط**: `max |difference| = 0.000000` على `1,160` tweet
- بعد الحل: Q1 median `1.9 s` على `100/s` (trigger 2 s)، و Q2 `3.8 s` (trigger 5 s)

✅ **فحص بـ MongoDB** (`evaluation/check_status.js`)، تشغيل `100/s` + `burst 100`:

| الفحص | النتيجة |
|---|---|
| عدد كل status | `unknown 8,392` (متوسط prob `0.04`)، `likely_rumor 1,394` (`0.96`)، `known_rumor 312` |
| `known_rumor` بدون match، أو معه `rumor_prob` | `0` و `0` ✅ |
| `likely_rumor` و `rumor_prob < 0.7` | `0` ✅ |
| `unknown` / `likely_rumor` بدون `rumor_prob` | `0` ✅ |
| `likely_rumor` حسب الـ truth | `False 1,333`، `Other 41`، `True 20` |

⚠️ **انتبهي:** الـ `96%` صح بالـ stream **مش رقم حقيقي**. الـ replayer بيبعث نفس tweets ArCOV19، و ~88% منها كانت بالـ training. الرقم الصادق هو تبع الـ 38 claim (`precision 0.77`)، وهاد اللي بينكتب بالـ paper.

**كيف تفحصي بـ MongoDB:**
```bash
docker exec -i rr-mongodb mongosh rumor_radar --quiet < evaluation/check_status.js
# أو يدوياً:
docker exec -it rr-mongodb mongosh rumor_radar
db.posts.countDocuments({status: "likely_rumor"})
db.posts.find({status: "likely_rumor"}, {text: 1, rumor_prob: 1, _id: 0}).sort({rumor_prob: -1}).limit(3)
db.posts.find({status: "known_rumor"}, {text: 1, "match.claim_id": 1, "match.similarity": 1, _id: 0}).limit(3)
```

**حدود v1 (للـ paper):** نص بس، بدون features الحساب (عدد المتابعين...) أو الانتشار (عدد الـ shares)، لأنه ArCOV19 ما فيها حسابات حقيقية. والداتا كلها COVID، فممكن الموديل ما يعمل منيح على مواضيع ثانية.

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
| Q2 بيلحق على `300/s` | ✅ | median 3.6 s، والـ trigger 5 s |
| Q1 + Q2 مع بعض بيلحقوا على `100` و `300/s` | ✅ | Q1 1.6–1.8 s (trigger 2 s) |
| Q1 + Q2 مع بعض على `1000/s` | ❌ | Q1 median 4.5 s |
| alert عبر topic `matched` | ✅ | burst 200 → alert واحد (190 حساب) |
| LR model على claims ما شافها | ✅ | AUC `0.713`، precision `0.77` / recall `0.29` على `0.7` |
| `status` + `rumor_prob` بـ MongoDB | ✅ | 4 فحوصات قواعد = `0` أخطاء |
| Latency حقيقي (مش أول batch) | ⚠️ ما انقاس صح | بـ task 12 |
| Bloom filter، dashboard | ⏳ مش مبنيين | — |

---

## 6. شو لسا معلّق (لازم تعرفيه)

1. **الـ repo مش على GitHub.** لازم تعملي repo عام (public) اسمه `rumor-radar` على github.com، وبعدين:
   ```
   git remote add origin https://github.com/<username>/rumor-radar.git
   git push -u origin main
   ```
2. ~~شغل Q2 مش معمول له commit~~ ✅ انعمل (`3498505`)، وانشال `Pinned` (`ab9506a`).
3. ~~بطء Q2~~ ✅ انحلّ على `100` و `300/s` (القسم 4، Task 8). **ضايل:** Q1 + Q2 على `1000/s` بنفس الـ JVM.
4. **أول batch دايماً بطيء (10–25 s)** بسبب الـ JVM warm-up، فلازم نتجاهله بقياسات الـ latency (السكريبت بيشيل أول 3).
5. **قرار تصميم للـ Bloom filter (task 10، لسا ما انبنى):**
   - الـ key: إمّا `post_id`، وهيك بنرمي الرسالة اللي وصلت مرتين (duplicate delivery)
   - أو `hash(author_id + normalized text)`، وهيك بنرمي نفس الحساب لما يبعث نفس النص كذا مرة (spam)
   - **ممنوع** نرمي shares من **حسابات مختلفة**، لأنه هاد بالضبط اللي Q2 بيعدّه كانتشار. مثال: 200 حساب نشروا نفس الإشاعة = انتشار حقيقي، مش تكرار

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

# 4) الـ jar + الـ LSH index (مرة وحدة، ~25 ثانية)
export SPARK_HOME="D:/spark-env/spark-3.4.1-bin-hadoop3"
bash spark/submit.sh build                        # بعد كل تعديل بالكود
bash spark/submit.sh rumorradar.BuildClaimIndex   # لازم: self-match: 6222 / 6222

# 5) الـ stream (terminal 1)
bash spark/submit.sh rumorradar.RunAll alertAccounts=50       # Q1 + Q2 مع بعض
#    أو Q1 لحاله على الشاشة:  bash spark/submit.sh rumorradar.Q1Ingest sink=console

# 6) السيرفر (terminal 2، من مجلد الـ repo)
.venv/Scripts/python producer/replayer.py --rate 100 --interval 2
#    وهو شغّال:  burst 300  |  rate 500  |  stats

# 7) فحص النتائج
docker exec -i rr-mongodb mongosh rumor_radar --quiet < evaluation/check_matches.js
```

⚠️ إذا الـ replayer طبع `Connect to ... failed`: Docker Desktop طافي. شغّليه وبعدين `docker compose up -d`.

### فيديو الـ progress check (`12 Dec`، ≤ 3 دقايق)
المطلوب: "records ماشية من Kafka لـ Spark streaming query شغّالة". انفحص من جديد `2026-12-03`، والسكريبت دقيقة بدقيقة بـ `docs/progress_video_script.md`. بالمختصر:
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
| ليش Q2 بيقرأ من `matched` مش من `posts`؟ | المطابقة غالية، فبتنعمل مرة وحدة بـ Q1. وQ2 لسا stateful وبيقرأ من Kafka. والـ key `claim_id` بيخلّي كل إشاعة على partition واحد |
| شو بيصير إذا `matched` فيه تكرار؟ | الـ HLL ما بيتأثر (نفس الحساب)، والـ `count(*)` ممكن يزيد شوي. والـ alert مبني على الحسابات |
| ليش قسمتي الـ train/test حسب الـ claim؟ | عشان الموديل ما يشوف نفس الإشاعة بالـ train والـ test. وبالـ stream شغلته بالضبط الإشاعات الجديدة |
| ليش الـ threshold `0.7`؟ | الـ `likely_rumor` بيروح لمراجعة إنسان، فبدنا precision عالي (`0.77`)، حتى لو الـ recall أقل |
| ليش ما استعملتي `model.transform` بالـ stream؟ | كان كل task يفكّ الموديل من جديد (`~0.5 s`). بعثنا الأرقام كـ broadcast، وحسبنا نفس المعادلة، وتأكدنا إنه الفرق `0` |
| ليش كان Q2 بطيء؟ | مش من المطابقة! على Windows، كتابة ملفات الـ checkpoint كانت تاخد ~1 s بكل batch، وKafka كان يستنى 0.5 s. قسنا كل إشي لحاله، والأرقام بـ `batches.csv` |
| الـ HLL بيعطي رقم أكبر من الـ posts؟ | آه، لأنه تقريبي. الخطأ المتوقع 1.6% (`m = 4096`) |
| شو حدود الـ LSH؟ | Jaccard بيظلم الـ posts الطويلة. الـ posts اللي ما بتنطابق بتروح للـ LR model |

---

## 9. الخطوات الجاية

| متى | شو |
|---|---|
| هلأ | push على GitHub (لما يكون الـ repo جاهز) |
| قبل `12 Dec` | فيديو الـ progress check (≤ 3 دقايق) → Slack |
| `13–18 Dec` | Bloom filter، evaluation (LSH/HLL/Bloom + throughput على 3 سرعات)، batch queries |
| `18–21 Dec` | Streamlit dashboard |
| `21–23 Dec` | Paper (ACM sigconf، 4 صفحات) + فيديو نهائي (≤ 5 دقايق) → Slack قبل `23 Dec 23:59` |
| `26 Dec` | الـ demo المباشر |
