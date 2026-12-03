# سكريبت فيديو الـ progress check (≤ 3 دقايق، آخر موعد `12 Dec 23:59`)

المطلوب بالـ brief: **records ماشية من Kafka لـ Spark streaming query شغّالة.**
تم فحص هاد السيناريو كامل بـ `2026-12-03`، والأرقام تحت هي اللي طلعت فعلاً.

## قبل التسجيل (مش جوّا الفيديو)

```powershell
docker compose up -d                                  # Kafka + MongoDB
Remove-Item -Recurse -Force checkpoints/q1-console    # يبلّش من أول، بدون رسائل قديمة
```
- افتحي **2 terminals** جنب بعض: يسار = Spark، يمين = replayer
- كبّري الخط (Ctrl +) عشان الأرقام تبيّن بالفيديو
- terminal اليسار: شغّلي `cd spark` ثم `sbt "runMain rumorradar.Q1Ingest sink=console"` واستني لحد ما يطلع `>>> stream started: q1` (حوالي 30 ثانية)
  - هيك ما بنضيّع وقت الفيديو على تشغيل sbt

## التسجيل

| الوقت | وين | شو تعملي | شو تقولي / تأشّري عليه |
|---|---|---|---|
| `0:00–0:20` | الشاشة كاملة | فرجي الـ 2 terminals | "اليمين هو السيرفر (replayer) بيبعث posts لـ Kafka. اليسار Spark Structured Streaming بيقرأ من Kafka" |
| `0:20–0:30` | terminal ثالث أو قبل التسجيل | `docker logs rr-kafka-init` | أشّري على `Topic: posts PartitionCount: 6` → "6 partitions، والـ key هو `author_id`" |
| `0:30–1:00` | اليمين | `.venv/Scripts/python producer/replayer.py --rate 100 --interval 2` | أشّري على `tick: sent 200 posts` كل ثانيتين |
| `1:00–1:30` | اليسار | — | أشّري على `>>> [q1] batch 12 \| rows 206`: "كل tick = batch واحد، ~200 row". وأشّري على `offsets p0=... p5=...`: "الـ offsets بتزيد، يعني Spark عم يقرأ رسائل جديدة" |
| `1:30–2:00` | اليمين | اكتبي `rate 1000` + Enter | اليسار: الـ batch بيصير `rows 2000` ثم `4000`. "غيّرت السرعة وهو شغّال، والـ stream لحقها" |
| `2:00–2:10` | اليمين | اكتبي `rate 100` | الـ batches بترجع ~`200` |
| `2:10–2:45` | اليمين | اكتبي `burst 100` | اليمين بيطبع `burst scheduled: 100 posts about MIS_755 ...`. اليسار، بالجدول: rows فيها `type = burst`، `claim_id = MIS_755`، `sim 1.0 / 0.94 / 0.88`. "إشاعة مكذّبة معاد صياغتها، والنظام ربطها بالـ claim الصح من AraFacts رغم تغيير الكلمات" |
| `2:45–3:00` | — | — | "الجاي: Q2 (windows 10 دقايق، HyperLogLog، alerts) وهو مبني، وBloom filter، وLR model، والـ dashboard" |

## شو كان شكل الـ output الحقيقي بالفحص

```
>>> [q1] batch    4 | rows   2000 | in   999.5 rows/s | ...      ← بعد rate 1000
>>> [q1] batch    5 | rows   4000 | in  1309.3 rows/s | ...
>>> [q1] batch   12 | rows    206 | in   112.9 rows/s | ...      ← بعد rate 100
|acc_02319|burst|1811 |MIS_755 |1.0   |true |نتنياهو يكشف في خطاب له امام الكنيست ...
|acc_01787|burst|2098 |MIS_755 |0.9375|true |عاجل نتنياهو يكشف في خطاب له امام ...
|acc_03976|burst|3014 |MIS_755 |0.875 |true |يقولون ان نتنياهو يكشف في خطاب ...
```
(`latency_ms` ~2000 = الوقت من لحظة إرسال السيرفر لحد ما Spark طابق الـ post)

## ملاحظات
- الـ `burst` بيختار claim عشوائي. إذا بدك claim محدد: `burst 100 MIS_755`
- إذا طلع `WARN ProcessingTimeExecutor: Current batch is falling behind`: طبيعي على `1000/s` لثواني، وبيروح لما ترجعي `rate 100`
- إذا الـ replayer طبع `Connect to ... failed`: Docker Desktop طافي
- بعد التسجيل: ارفعيه (YouTube unlisted أو Drive)، وابعتي الرابط على Slack قبل `12 Dec 23:59`
