package rumorradar

import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.classification.LogisticRegressionModel
import org.apache.spark.ml.feature.{HashingTF, IDFModel}
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/** Rumor-probability model (v1, text only) for posts that match NO known claim.
  *
  * The same feature code is used in training (TrainRumorModel) and in streaming (Q1), so both see identical features.
  * Input columns:  text (raw post) and text_norm (ArabicText.normalize).
  * Features:
  *   rm_tokens    words of text_norm (same tokens as the LSH matcher: distinct, no stop words)
  *                -> HashingTF -> IDF            (inside the saved PipelineModel)
  *   rm_urgency   how many urgency/call-to-share words, e.g. "عاجل", "انشروا"   (counted on text_norm)
  *   rm_has_link  1 if the raw text has a link (http, www, t.co), else 0         (normalize removes links, so: raw text)
  *   rm_excl      number of "!" in the raw text, capped at 5
  */
object RumorModel {
  val ModelPath = "models/rumor_lr"

  // already normalized (ة->ه, أ->ا, ى->ي), because we search in text_norm
  val UrgencyWords: Seq[String] = Seq(
    "عاجل", "انشروا", "انشر", "انشري", "شاركوا", "شارك", "حصري", "خطير", "تحذير", "احذروا", "انتبهوا", "سارعوا", "فورا")

  /** Character n-grams of every word, e.g. n=3: "كورونا" -> "_كو", "كور", "ورو", "رون", "ونا", "نا_".
    * "والكورونا", "بالكورونا" and "كورونا" are different words but share most of their n-grams,
    * so the model can learn from Arabic words with prefixes (و، ب، ال) as one. 0 = off. */
  var CharN: Int = 0

  private def charGrams(textNorm: Column, n: Int): Column = {
    val words = filter(split(textNorm, " "), (w: Column) => length(w) > 0)
    flatten(transform(words, (w: Column) => {
      val p = concat(lit("_"), w, lit("_"))
      // "#" in front, so an n-gram never equals a word token
      transform(sequence(lit(1), greatest(length(p) - n + 1, lit(1))), (i: Column) => concat(lit("#"), p.substr(i, lit(n))))
    }))
  }

  def prepare(df: DataFrame): DataFrame = {
    val words = split(col("text_norm"), " ")
    val wordTokens = ClaimMatcher.tokens(col("text_norm"))
    df.withColumn("rm_tokens", if (CharN > 0) concat(wordTokens, charGrams(col("text_norm"), CharN)) else wordTokens)
      .withColumn("rm_urgency", size(filter(words, (w: Column) => w.isin(UrgencyWords: _*))).cast("double"))
      .withColumn("rm_has_link", when(col("text").rlike("(?i)(https?://|www\\.|t\\.co/)"), 1.0).otherwise(0.0))
      .withColumn("rm_excl", least((length(col("text")) - length(regexp_replace(col("text"), "!", ""))).cast("double"), lit(5.0)))
  }

  /** Columns the pipeline adds; dropped after we read the probability. */
  val TempCols: Seq[String] = Seq("rm_tokens", "rm_urgency", "rm_has_link", "rm_excl", "rm_tf", "rm_tfidf",
    "rm_features", "rawPrediction", "probability", "prediction")

  /** posts (text, text_norm) -> same rows + rumor_prob = P(rumor), using the PipelineModel directly.
    * Used for evaluation. In streaming this was slow: every task of every job deserialized the model
    * (2 x 65,536 numbers), ~0.5 s per task. Q1 uses scorer() instead. */
  def score(posts: DataFrame, model: PipelineModel): DataFrame =
    model.transform(prepare(posts))
      .withColumn("rumor_prob", round(vector_to_array(col("probability"))(1), 4))
      .drop(TempCols: _*)

  /** The numbers the trained model needs, sent ONCE to the executors as a broadcast (like the LSH index). */
  case class Weights(htf: HashingTF, idf: Array[Double], coef: Array[Double], intercept: Double)

  /** A scoring function equal to the PipelineModel, but the model numbers travel as one broadcast.
    * Logistic regression: p = 1 / (1 + e^-(intercept + Σ coef_i * x_i)), x = [tf-idf of the words, urgency, link, "!"]. */
  def scorer(spark: SparkSession, model: PipelineModel): DataFrame => DataFrame = {
    val htf = model.stages(0).asInstanceOf[HashingTF]
    val idf = model.stages(1).asInstanceOf[IDFModel].idf.toArray
    val lr  = model.stages(3).asInstanceOf[LogisticRegressionModel]
    val w = spark.sparkContext.broadcast(Weights(htf, idf, lr.coefficients.toArray, lr.intercept))
    val prob = udf { (tokens: Seq[String], urgency: Double, hasLink: Double, excl: Double) =>
      val m = w.value
      val n = m.idf.length                                       // 65,536 word features, then the 3 cues
      val tf = tokens.groupBy(t => m.htf.indexOf(t)).map { case (i, ts) => i -> ts.size.toDouble }   // HashingTF
      var z = m.intercept
      tf.foreach { case (i, c) => z += m.coef(i) * c * m.idf(i) }                                  // TF * IDF * weight
      z += m.coef(n) * urgency + m.coef(n + 1) * hasLink + m.coef(n + 2) * excl
      1.0 / (1.0 + math.exp(-z))                                                                   // sigmoid
    }
    (posts: DataFrame) => prepare(posts)
      .withColumn("rumor_prob", round(prob(col("rm_tokens"), col("rm_urgency"), col("rm_has_link"), col("rm_excl")), 4))
      .drop(TempCols: _*)
  }

  def load(): Option[PipelineModel] =
    try Some(PipelineModel.load(ModelPath))
    catch { case _: Exception =>
      println(s">>> WARNING: no rumor model at $ModelPath (run TrainRumorModel first) -> rumor_prob = null"); None }
}
