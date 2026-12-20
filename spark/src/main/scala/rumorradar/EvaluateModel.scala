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
  * Options: part=all|cost|quality    rounds=20    trainClaims=100  seed=2026  (must be the values used in training)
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
    spark.stop()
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
