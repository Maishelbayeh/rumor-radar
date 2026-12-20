package rumorradar

import org.apache.spark.ml.{Pipeline, PipelineModel}
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.feature.{HashingTF, IDF, VectorAssembler}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/** Offline training (batch, run once) of the rumor-probability model used by Q1 for posts with no LSH match.
  *
  * Data: ArCOV19-Rumors tweets. Each tweet belongs to one of 138 claims and has a label:
  *   False = the tweet spreads a false claim  -> rumor = 1
  *   True / Other = it states a true claim, denies the rumor, or only talks about it -> rumor = 0
  *   (option negatives=true: drop Other, train True vs False only)
  * SPLIT BY CLAIM: ~100 claims for training, the other ~38 for testing. All tweets of a claim are on the same side,
  * so the test measures how the model does on rumors it has NEVER seen (that is its job in Q1).
  * Model: HashingTF + IDF on the words, plus 3 cues (urgency words, has link, "!" count) -> LogisticRegression.
  * Class weights: rumors are ~19% of the tweets, so each rumor tweet weighs (#non-rumor / #rumor) in training.
  *
  * Run (from repo root):  bash spark/submit.sh rumorradar.TrainRumorModel
  * Options: trainClaims=100  seed=2026  negatives=all|true  regParam=0.01  save=true
  *          features=text|spread|both   spreadHours=1   (spread = SpreadFeatures: retweets / replies in the first hours)
  *          Only features=text is saved for Q1 (the streaming scorer knows the text features only).
  * Output: models/rumor_lr (PipelineModel) + precision / recall / F1 on the test claims.
  */
object TrainRumorModel {
  /** ArCOV19 tweets + claim id (from the file name claimNNN.txt) + label. */
  def loadTweets(spark: SparkSession): DataFrame =
    spark.read.option("header", "true").option("sep", "\t").option("multiLine", "true").option("escape", "\"")
      .csv("data/raw/arcov19_rumors/relevant_tweets/*.txt")
      .withColumn("claim_id", regexp_extract(input_file_name(), "claim(\\d+)\\.txt", 1))
      .select(col("claim_id"), col("tweetID").as("tweet_id"), col("tweetText").as("text"), col("label").as("tweet_label"))
      .where(col("text").isNotNull && col("tweet_label").isin("True", "False", "Other"))

  /** Split by CLAIM: shuffle the claim ids with a fixed seed, the first trainClaims -> train. */
  def trainClaimIds(tweets: DataFrame, trainClaims: Int, seed: Long): Set[String] = {
    val claimIds = tweets.select("claim_id").distinct().collect().map(_.getString(0)).sorted
    new scala.util.Random(seed).shuffle(claimIds.toSeq).take(trainClaims).toSet
  }

  def main(args: Array[String]): Unit = {
    val opt = Common.parseArgs(args)
    val spark = Common.session("RumorRadar-TrainRumorModel", opt + ("partitions" -> "8"))
    val trainClaims = opt.getOrElse("trainClaims", "100").toInt
    val seed = opt.getOrElse("seed", "2026").toLong

    // 1) tweets + claim id (from the file name claimNNN.txt) + label
    val all = loadTweets(spark)
    val features = opt.getOrElse("features", "text")
    val withSpread =
      if (features == "text") all
      else SpreadFeatures.add(all, SpreadFeatures.load(spark, opt.getOrElse("spreadHours", "1").toDouble))
    val data = (if (opt.getOrElse("negatives", "all") == "true") withSpread.where(col("tweet_label") =!= "Other") else withSpread)
      .withColumn("label", when(col("tweet_label") === "False", 1.0).otherwise(0.0))
      .withColumn("text_norm", ArabicText.normalize(col("text")))
      .withColumn("rid", monotonically_increasing_id())             // row id, to compare two scorings row by row
      .cache()

    // 2) split by CLAIM
    val trainSet = trainClaimIds(data, trainClaims, seed)
    val testClaims = data.select("claim_id").distinct().count() - trainSet.size
    val isTrain = col("claim_id").isin(trainSet.toSeq: _*)
    val train0 = RumorModel.prepare(data.where(isTrain))
    val test = RumorModel.prepare(data.where(!isTrain))

    val counts = train0.groupBy("label").count().collect().map(r => r.getDouble(0) -> r.getLong(1)).toMap
    val posWeight = counts.getOrElse(0.0, 1L).toDouble / counts.getOrElse(1.0, 1L)
    val train = train0.withColumn("weight", when(col("label") === 1.0, posWeight).otherwise(1.0))
    println(f">>> claims: ${trainSet.size} train, $testClaims test | tweets: ${train.count()} train " +
      f"(${counts.getOrElse(1.0, 0L)} rumor), ${test.count()} test (${test.where(col("label") === 1.0).count()} rumor) | rumor weight $posWeight%.2f")

    // 3) pipeline: words -> TF -> IDF, + cues (+ spread) -> one vector -> logistic regression
    val textCols = Seq("rm_tfidf", "rm_urgency", "rm_has_link", "rm_excl")
    val inputCols = features match {
      case "text"   => textCols
      case "spread" => SpreadFeatures.Cols
      case "both"   => textCols ++ SpreadFeatures.Cols
      case other    => sys.error(s"features=$other: use text, spread or both")
    }
    println(s">>> features=$features -> ${inputCols.mkString(", ")}")
    val pipeline = new Pipeline().setStages(Array(
      new HashingTF().setInputCol("rm_tokens").setOutputCol("rm_tf").setNumFeatures(1 << 16),
      new IDF().setInputCol("rm_tf").setOutputCol("rm_tfidf").setMinDocFreq(2),
      new VectorAssembler().setInputCols(inputCols.toArray).setOutputCol("rm_features"),
      new LogisticRegression().setFeaturesCol("rm_features").setLabelCol("label").setWeightCol("weight")
        .setRegParam(opt.getOrElse("regParam", "0.01").toDouble).setMaxIter(100)))
    val t0 = System.nanoTime()
    val model = pipeline.fit(train)
    println(f">>> trained in ${(System.nanoTime() - t0) / 1e9}%.1f s")
    if (opt.getOrElse("save", "true") == "true" && features == "text") {          // save=false: only compare settings, keep the saved model
      model.write.overwrite().save(RumorModel.ModelPath)
      println(s">>> saved ${RumorModel.ModelPath}")
    }

    // 4) evaluation on the TEST claims
    val scored = model.transform(test).withColumn("p", vector_to_array_p1(col("probability"))).cache()
    val auc = new BinaryClassificationEvaluator().setLabelCol("label").setRawPredictionCol("rawPrediction").evaluate(scored)
    println(f">>> test ROC AUC $auc%.3f   (0.5 = random guess)")
    Seq(0.5, 0.7).foreach(th => report(scored, th))

    if (features == "text") {
    // Q1 scores with RumorModel.scorer (broadcast weights + our own sigmoid). It must give the SAME numbers.
    val testRaw = data.where(!isTrain)
    val viaPipeline = RumorModel.score(testRaw, model).select(col("rid"), col("rumor_prob").as("p1"))
    val viaScorer = RumorModel.scorer(spark, model)(testRaw).select(col("rid"), col("rumor_prob").as("p2"))
    val maxDiff = viaPipeline.join(viaScorer, "rid").agg(max(abs(col("p1") - col("p2")))).head().getDouble(0)
    println(f">>> scorer used by Q1 vs PipelineModel.transform: max |difference| = $maxDiff%.6f over ${testRaw.count()} tweets")
    }
    println(">>> highest-probability test tweets:")
    scored.orderBy(desc("p")).select(col("claim_id"), col("tweet_label"), round(col("p"), 3).as("rumor_prob"),
      substring(col("text_norm"), 1, 70).as("text_norm")).show(8, truncate = false)
    spark.stop()
  }

  private def vector_to_array_p1(c: org.apache.spark.sql.Column) = org.apache.spark.ml.functions.vector_to_array(c)(1)

  /** precision / recall / F1 of the rumor class when we call a tweet a rumor if p >= threshold. */
  private def report(scored: DataFrame, threshold: Double): Unit = {
    val r = scored.agg(
      sum(when(col("p") >= threshold && col("label") === 1.0, 1).otherwise(0)).as("tp"),
      sum(when(col("p") >= threshold && col("label") === 0.0, 1).otherwise(0)).as("fp"),
      sum(when(col("p") < threshold && col("label") === 1.0, 1).otherwise(0)).as("fn"),
      sum(when(col("p") < threshold && col("label") === 0.0, 1).otherwise(0)).as("tn")).head()
    val (tp, fp, fn, tn) = (r.getLong(0), r.getLong(1), r.getLong(2), r.getLong(3))
    val precision = if (tp + fp == 0) 0.0 else tp.toDouble / (tp + fp)
    val recall = if (tp + fn == 0) 0.0 else tp.toDouble / (tp + fn)
    val f1 = if (precision + recall == 0) 0.0 else 2 * precision * recall / (precision + recall)
    println(f">>> threshold $threshold%.1f: precision $precision%.3f  recall $recall%.3f  F1 $f1%.3f   (TP $tp, FP $fp, FN $fn, TN $tn)")
  }
}
