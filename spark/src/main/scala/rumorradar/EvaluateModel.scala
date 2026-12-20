package rumorradar

import java.io.{File, PrintWriter}

import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.classification.LogisticRegressionModel
import org.apache.spark.ml.feature.{HashingTF, IDFModel}
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.functions._

/** Batch job: is the machine-learning step WORTH it, and does it DELAY the rest of the pipeline?
  *
  * 1. cost   time of one 2,000-post micro-batch (= 1,000 posts/s x 2 s): normalize | LSH match | LSH match + rumor
  *           model (Q1's broadcast scorer) | the same with PipelineModel.transform. -> evaluation/results/stage_cost.csv
  * 2. value  on the 38 test claims the model has never seen, how many rumor tweets are found, and how many of the
  *           flagged tweets are really rumors, by: LSH only | urgency-word rule (no ML) | model | LSH + model.
  *                                                                                  -> evaluation/results/ml_value.csv
  * 3. curve  precision / recall of the model for every threshold                    -> evaluation/results/ml_thresholds.csv
  * 4. words  the weight of every word (IDF x coefficient) -> MongoDB `model_words`, so the dashboard can show
  *           WHICH words pushed a post towards "rumor".
  *
  * Run:  bash spark/submit.sh rumorradar.EvaluateModel       (needs BuildClaimIndex and TrainRumorModel)
  * 5. worth  is the model needed (False tweets LSH misses) and does it beat simple baselines? -> ml_need.csv, ml_baselines.csv
  *
  * Options: part=all|cost|quality|worth    rounds=20    trainClaims=100  seed=2026  (must be the values used in training)
  */
object EvaluateModel {
  private val Out = "evaluation/results"

  def main(args: Array[String]): Unit = {
    val opt = Common.parseArgs(args)
    val spark = Common.session("RumorRadar-EvaluateModel", opt)
    val part = opt.getOrElse("part", "all")
    val model = PipelineModel.load(RumorModel.ModelPath)
    val index = ClaimMatcher.loadIndex(spark)
    val tweets = TrainRumorModel.loadTweets(spark).withColumn("post_id", col("tweet_id")).cache()
    if (part == "all" || part == "cost") cost(spark, tweets, index, model, opt.getOrElse("rounds", "20").toInt)
    if (part == "all" || part == "quality") {
      val train = TrainRumorModel.trainClaimIds(tweets, opt.getOrElse("trainClaims", "100").toInt, opt.getOrElse("seed", "2026").toLong)
      quality(spark, tweets.where(!col("claim_id").isin(train.toSeq: _*)), index, model)
      words(spark, tweets, model, Common.mongoUri(opt))
    }
    if (part == "all" || part == "worth") {
      val train = TrainRumorModel.trainClaimIds(tweets, opt.getOrElse("trainClaims", "100").toInt, opt.getOrElse("seed", "2026").toLong)
      worth(spark, tweets, train, index, model, opt.getOrElse("seed", "2026").toLong)
    }
    spark.stop()
  }

  // ------------------------------------------------------------------------------------------- 5. worth it?
  /** need      every False tweet of ArCOV19: how many have NO LSH match (best similarity < 0.5)? Without the model
    *           the system says nothing about them. How many of those does the model flag (test claims only:
    *           on the 100 training claims the model has seen these very tweets).          -> ml_need.csv
    * baselines on the 38 test claims: random score | keyword rule (score = number of urgency words) | LR model.
    *           AUC, precision / recall at 0.5 and 0.7, and a 1,000-round bootstrap over CLAIMS of the AUC
    *           difference model - keyword (is the gap bigger than the noise of 38 claims?).  -> ml_baselines.csv */
  private def worth(spark: SparkSession, tweets: DataFrame, train: Set[String], index: ClaimMatcher.Index,
                    model: PipelineModel, seed: Long): Unit = {
    val rows = RumorModel.prepare(RumorModel.scorer(spark, model)(
        ClaimMatcher.matchPosts(tweets.withColumn("text_norm", ArabicText.normalize(col("text"))), index, 0.5)))
      .select(col("claim_id"), (col("tweet_label") === "False").as("rumor"),
        coalesce(col("match.similarity"), lit(0.0)).as("sim"), col("rumor_prob").as("p"), col("rm_urgency").as("urg"))
      .collect().map(r => (r.getString(0), r.getBoolean(1), r.getDouble(2), r.getDouble(3), r.getDouble(4)))
    // (claim, rumor, similarity, model p, urgency words)

    // ---- need
    val falseTweets = rows.filter(_._2)
    val missed = falseTweets.filter(_._3 < 0.5)
    val missedTest = missed.filter(r => !train.contains(r._1))
    def need(name: String, n: Long) = f"$name,$n,${n.toDouble / falseTweets.length}%.4f"
    writeCsv("ml_need.csv", "what,tweets,share_of_false_tweets", Seq(
      need("False tweets (all 138 claims)", falseTweets.length),
      need("False tweets with an LSH match (sim >= 0.5)", falseTweets.length - missed.length),
      need("False tweets with NO LSH match (sim < 0.5)", missed.length),
      need("  of these on the 38 test claims", missedTest.length),
      need("  test: model flags p >= 0.7", missedTest.count(_._4 >= 0.7)),
      need("  test: model flags p >= 0.5", missedTest.count(_._4 >= 0.5)),
      need("  test: keyword rule flags (>= 1 urgency word)", missedTest.count(_._5 > 0)),
      need("  train claims (seen in training, inflated): model p >= 0.7", missed.count(r => train.contains(r._1) && r._4 >= 0.7))))

    // ---- baselines on the test claims
    val rnd = new scala.util.Random(seed)
    val test = rows.filter(r => !train.contains(r._1)).map(r => (r._1, r._2, rnd.nextDouble(), r._5, r._4))
    // (claim, rumor, random score, keyword score, model score)
    val labels = test.map(_._2)
    val auc = Map("random" -> EvaluateModel.auc(test.map(_._3), labels),
      "keyword rule" -> EvaluateModel.auc(test.map(_._4), labels),
      "LR model" -> EvaluateModel.auc(test.map(_._5), labels))
    val rumors = test.count(_._2)
    def pr(flag: Array[Boolean]) = {
      val hits = flag.zip(test).count { case (f, t) => f && t._2 }
      val flagged = flag.count(identity)
      (flagged, hits, hits.toDouble / math.max(1, flagged), hits.toDouble / rumors)
    }
    def line(method: String, auc: Double, rule: String, flag: Array[Boolean]) = {
      val (f, h, p, r) = pr(flag)
      f"$method,${test.length},$rumors,$auc%.4f,$rule,$f,$h,$p%.4f,$r%.4f"
    }
    val ruleFlags = test.map(_._4 > 0)
    val k = ruleFlags.count(identity)                    // the rule flags k tweets; the model's top k for a fair comparison
    val topK = test.map(_._5).sorted(Ordering[Double].reverse).apply(k - 1)
    val lines = Seq(
      line("random", auc("random"), "u >= 0.5", test.map(_._3 >= 0.5)),
      line("random", auc("random"), "u >= 0.7", test.map(_._3 >= 0.7)),
      line("keyword rule", auc("keyword rule"), ">= 1 urgency word", ruleFlags),
      line("LR model", auc("LR model"), "p >= 0.5", test.map(_._5 >= 0.5)),
      line("LR model", auc("LR model"), "p >= 0.7", test.map(_._5 >= 0.7)),
      line("LR model", auc("LR model"), s"top $k (as many as the rule)", test.map(_._5 >= topK)))

    // bootstrap over claims: resample the 38 claims with replacement, AUC(model) - AUC(keyword)
    val byClaim = test.groupBy(_._1).values.toArray
    val boot = new scala.util.Random(seed)
    val diffs = (1 to 1000).map { _ =>
      val s = Array.fill(byClaim.length)(byClaim(boot.nextInt(byClaim.length))).flatten
      if (s.exists(_._2) && s.exists(!_._2)) EvaluateModel.auc(s.map(_._5), s.map(_._2)) - EvaluateModel.auc(s.map(_._4), s.map(_._2))
      else Double.NaN
    }.filterNot(_.isNaN).sorted
    val ci = f"${diffs((diffs.size * 0.025).toInt)}%.4f..${diffs((diffs.size * 0.975).toInt)}%.4f"
    val better = diffs.count(_ > 0).toDouble / diffs.size
    writeCsv("ml_baselines.csv", "method,tweets,rumors,auc,rule,flagged,hits,precision,recall", lines :+
      f"AUC model - keyword (bootstrap over 38 claims),${test.length},$rumors,${auc("LR model") - auc("keyword rule")}%.4f,95%% CI $ci; model better in ${better * 100}%.1f%% of rounds,,,,")
  }

  /** ROC AUC = P(score of a random rumor > score of a random non-rumor), ties count 1/2 (Mann-Whitney). */
  def auc(score: Array[Double], label: Array[Boolean]): Double = {
    val sorted = score.zip(label).sortBy(_._1)
    var rankSumPos = 0.0
    var i = 0
    while (i < sorted.length) {                         // average rank for a group of equal scores
      var j = i
      while (j < sorted.length && sorted(j)._1 == sorted(i)._1) j += 1
      val avgRank = (i + 1 + j) / 2.0
      (i until j).foreach(t => if (sorted(t)._2) rankSumPos += avgRank)
      i = j
    }
    val pos = label.count(identity).toDouble
    val neg = label.length - pos
    (rankSumPos - pos * (pos + 1) / 2) / (pos * neg)
  }

  private def writeCsv(name: String, header: String, rows: Seq[String]): Unit = {
    new File(Out).mkdirs()
    val w = new PrintWriter(new File(s"$Out/$name"), "UTF-8")
    try { w.println(header); rows.foreach(w.println) } finally w.close()
    println(s">>> wrote $Out/$name"); rows.foreach(r => println(s"      $r"))
  }

  // ------------------------------------------------------------------------------------------- 1. cost
  private def cost(spark: SparkSession, tweets: DataFrame, index: ClaimMatcher.Index, model: PipelineModel, rounds: Int): Unit = {
    val batch = tweets.select("post_id", "text").limit(2000).repartition(6).cache()     // 6 partitions, like topic `posts`
    def normalize = batch.withColumn("text_norm", ArabicText.normalize(col("text")))
    // Q1 keeps the cleaned micro-batch in memory (batch.persist) before matching, so cleaning runs once. Same here.
    val clean = normalize.cache()
    println(s">>> cost: batch of ${clean.count()} posts, $rounds rounds")
    val scorer = RumorModel.scorer(spark, model)
    def matched = ClaimMatcher.matchPosts(clean, index, 0.5)
    val steps: Seq[(String, () => DataFrame)] = Seq(
      "normalize" -> (() => normalize),
      "lsh" -> (() => matched),
      "lsh+model" -> (() => scorer(matched)),
      "lsh+model_slow" -> (() => RumorModel.score(matched, model)))
    // all variants in every round, so a slow moment of the laptop hits all of them; first 5 rounds = JVM warm-up
    val ms = (1 to rounds + 5).flatMap { r =>
      steps.map { case (name, df) =>
        val t0 = System.nanoTime()
        df().write.format("noop").mode(SaveMode.Overwrite).save()                        // computes every column, stores nothing
        (r, name, (System.nanoTime() - t0) / 1e6)
      }
    }.filter(_._1 > 5)
    writeCsv("stage_cost.csv", "steps,posts,rounds,median_ms,p90_ms", steps.map { case (name, _) =>
      val t = ms.filter(_._2 == name).map(_._3).sorted
      f"$name,2000,$rounds,${t(t.size / 2)}%.1f,${t((t.size * 0.9).toInt)}%.1f"
    })
  }

  // ------------------------------------------------------------------------------------------- 2 + 3. quality
  private def quality(spark: SparkSession, test: DataFrame, index: ClaimMatcher.Index, model: PipelineModel): Unit = {
    val scored = RumorModel.prepare(RumorModel.scorer(spark, model)(ClaimMatcher.splitByVerdict(
        ClaimMatcher.matchPosts(test.withColumn("text_norm", ArabicText.normalize(col("text"))), index, 0.5))))
      .select((col("tweet_label") === "False").as("rumor"), col("matched"), col("rumor_prob").as("p"), (col("rm_urgency") > 0).as("urgent"))
      .collect().map(r => (r.getBoolean(0), r.getBoolean(1), r.getDouble(2), r.getBoolean(3)))
    val rumors = scored.count(_._1)
    println(s">>> quality: ${scored.length} tweets of unseen claims, $rumors rumors")

    def row(name: String, flag: ((Boolean, Boolean, Double, Boolean)) => Boolean): String = {
      val flagged = scored.filter(flag)
      val hits = flagged.count(_._1)
      f"$name,${scored.length},$rumors,${flagged.length},$hits,${hits.toDouble / math.max(1, flagged.length)}%.4f,${hits.toDouble / rumors}%.4f"
    }
    writeCsv("ml_value.csv", "method,tweets,rumors,flagged,hits,precision,recall", Seq(
      row("flag everything", _ => true),
      row("urgency words (rule)", _._4),
      row("LSH only", _._2),
      row("model only (p >= 0.7)", _._3 >= 0.7),
      row("LSH + model (p >= 0.7)", t => t._2 || t._3 >= 0.7),
      row("LSH + model (p >= 0.5)", t => t._2 || t._3 >= 0.5)))
    writeCsv("ml_thresholds.csv", "threshold,tweets,rumors,flagged,hits,precision,recall",
      (2 to 19).map(i => i * 0.05).map(t => row(f"$t%.2f", _._3 >= t)))
  }

  // ------------------------------------------------------------------------------------------- 4. words
  private def words(spark: SparkSession, tweets: DataFrame, model: PipelineModel, uri: String): Unit = {
    import spark.implicits._
    val htf = model.stages(0).asInstanceOf[HashingTF]
    val idf = model.stages(1).asInstanceOf[IDFModel].idf.toArray
    val lr = model.stages(3).asInstanceOf[LogisticRegressionModel]
    val coef = lr.coefficients.toArray
    val n = idf.length
    // the model only knows hash buckets, so we hash every word of the dataset and look up its bucket
    val vocabulary = tweets.select(explode(ClaimMatcher.tokens(ArabicText.normalize(col("text")))).as("w"))
      .groupBy("w").agg(count(lit(1)).as("tweets")).as[(String, Long)].collect()
    val weights = vocabulary.map { case (w, c) => val i = htf.indexOf(w); (w, idf(i) * coef(i), c) }.filter(_._2 != 0.0)
    val info = Seq(("__intercept", lr.intercept, 0L), ("__urgency", coef(n), 0L), ("__link", coef(n + 1), 0L), ("__excl", coef(n + 2), 0L))
    (weights.toSeq ++ info).toDF("_id", "weight", "tweets").coalesce(1)
      .write.format("mongodb").mode("overwrite")
      .option("spark.mongodb.connection.uri", uri)
      .option("spark.mongodb.database", MongoSide.Database)
      .option("spark.mongodb.collection", "model_words").save()
    println(s">>> MongoDB model_words: ${weights.length} words + intercept + 3 cues")
  }
}
