package rumorradar

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Micro-benchmark of the matching steps on the ArCOV19 tweets (static data, no streaming):
  * how much does each step add per post?  Run (from spark/):  sbt "runMain rumorradar.MatchBench"
  */
object MatchBench {
  def main(args: Array[String]): Unit = {
    val spark = Common.session("RumorRadar-MatchBench")
    val tweets = spark.read.option("header", "true").option("sep", "\t").option("multiLine", "true").option("escape", "\"")
      .csv("data/raw/arcov19_rumors/relevant_tweets/*.txt")
      .select(monotonically_increasing_id().cast("string").as("post_id"), col("tweetText").as("text"))
      .where(col("text").isNotNull)
      .repartition(6).cache()
    val n = tweets.count()
    val index = ClaimMatcher.loadIndex(spark)

    // run the plan fully (noop sink evaluates every column) and return milliseconds; best of 3 runs
    def time(df: DataFrame): Long = (1 to 3).map { _ =>
      val t0 = System.nanoTime(); df.write.format("noop").mode("overwrite").save(); (System.nanoTime() - t0) / 1000000
    }.min

    val norm   = tweets.withColumn("text_norm", ArabicText.normalize(col("text")))
    val toks   = norm.withColumn("tokens", ClaimMatcher.tokens(col("text_norm")))
      .withColumn("tokens", when(size(col("tokens")) > 0, col("tokens")).otherwise(array(lit("<empty>"))))
    val tf     = ClaimMatcher.hashingTF.transform(toks)
    val hashed = index.model.transform(tf)
    val full   = ClaimMatcher.matchPosts(norm, index, 0.5)
    val model  = RumorModel.load()
    val scored = model.map(m => "rumor model only" -> RumorModel.score(norm, m)).toSeq

    val steps = Seq("read (cached)" -> tweets, "+ normalize" -> norm, "+ tokens" -> toks, "+ HashingTF" -> tf,
      "+ MinHash (80)" -> hashed, "+ match (bands, Jaccard)" -> full) ++ scored
    println(f">>> $n tweets, 6 partitions, best of 3 runs")
    steps.foreach { case (name, df) =>
      val ms = time(df)
      println(f">>> $name%-26s $ms%6d ms total  ${ms.toDouble / n * 1000}%8.1f us/post")
    }
    spark.stop()
  }
}
