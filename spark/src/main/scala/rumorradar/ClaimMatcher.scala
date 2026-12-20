package rumorradar

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.ml.feature.{HashingTF, MinHashLSH, MinHashLSHModel}
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions._

import scala.util.hashing.MurmurHash3

/** MinHash LSH matching of posts to known (debunked) claims.
  *
  * Text -> set of words -> 80 MinHash values -> 20 bands of 4 values each.
  * A post becomes a CANDIDATE for a claim if at least one band is identical (all 4 values equal).
  * P(candidate) = 1 - (1 - J^4)^20, which jumps around J = (1/20)^(1/4) ≈ 0.47.
  * Spark's MinHashLSH alone uses r = 1 (OR only), so we compute the 80 hashes with it and do the banding ourselves.
  * For candidates only, we compute the exact Jaccard similarity and keep the best claim per post.
  * MurmurHash3.seqHash gives an Int key per band, the same in the batch index and in the streaming match.
  */
object ClaimMatcher {
  val Bands       = 20                // b
  val RowsPerBand = 4                 // r
  val NumHashes   = Bands * RowsPerBand
  val Seed        = 2026L

  val ModelPath  = "models/minhash_lsh"
  val ClaimsPath = "models/claim_index"     // claim_id, tokens, label
  val BandsPath  = "models/claim_bands"     // claim_id, band, key

  // Very common Arabic words (already normalized: ى->ي, ة->ه, أ->ا). They make unrelated texts look similar.
  val StopWords: Set[String] = Set(
    "في", "من", "علي", "الي", "عن", "ان", "او", "ثم", "مع", "هذا", "هذه", "ذلك", "تلك", "التي", "الذي", "الذين",
    "كان", "كانت", "يكون", "قد", "لا", "ما", "لم", "لن", "هو", "هي", "هم", "انه", "انها", "بعد", "قبل", "عند",
    "كل", "بين", "حتي", "اذا", "و", "يا", "تم", "ايضا", "غير", "منذ", "وفي", "ومن", "وعلي", "به", "بها", "له",
    "لها", "فيه", "فيها", "منه", "منها", "عليه", "عليها", "الا", "اي", "لقد", "وقد", "وهو", "وهي", "ولا", "اما")

  /** normalized text -> distinct words, without stop words and 1-letter tokens. Example:
    * "انتشر خبر ان الصين تقتل المصابين" -> [انتشر, خبر, الصين, تقتل, المصابين] */
  def tokens(textNorm: Column): Column = {
    val words = split(textNorm, " ")
    array_distinct(filter(words, w => length(w) > 1 && !w.isin(StopWords.toSeq: _*)))
  }

  // Set of words -> sparse binary vector (needed by MinHashLSH). Stateless: same mapping for claims and posts.
  val hashingTF: HashingTF = new HashingTF()
    .setInputCol("tokens").setOutputCol("features").setNumFeatures(1 << 18).setBinary(true)

  def newLsh(): MinHashLSH = new MinHashLSH()
    .setNumHashTables(NumHashes).setSeed(Seed).setInputCol("features").setOutputCol("hashes")

  /** 80 hash values -> 20 band keys (one number per band of 4 values). */
  def bandKeysOf(hs: Seq[Vector]): Seq[Int] =
    hs.map(_(0).toLong).grouped(RowsPerBand).map(g => MurmurHash3.seqHash(g)).toSeq
  val bandKeys: UserDefinedFunction = udf(bandKeysOf _)

  /** Add (band, key) rows: one row per band (used to build the index and for claim-claim comparisons). */
  def toBands(hashed: DataFrame, idCol: String): DataFrame =
    hashed.select(col(idCol), posexplode(bandKeys(col("hashes"))).as(Seq("band", "key")))

  /** Exact Jaccard of two word sets: |A ∩ B| / |A ∪ B| */
  def jaccard(a: Column, b: Column): Column =
    size(array_intersect(a, b)).cast("double") / size(array_union(a, b))

  /** The archive also holds claims that the fact-checkers CONFIRMED (label True, 198 of 6,222). Repeating one of those is
    * not a rumor. So after matching: `matched` stays true only for debunked claims, and `verified` marks confirmed ones. */
  val DebunkedLabels: Seq[String] = Seq("False", "Partly-false", "Sarcasm")
  def splitByVerdict(posts: DataFrame): DataFrame = posts
    .withColumn("verified", coalesce(col("matched") && col("match.claim_label") === "True", lit(false)))
    .withColumn("matched", coalesce(col("matched") && col("match.claim_label").isin(DebunkedLabels: _*), lit(false)))

  /** Result stored inside each post (embedded in MongoDB `posts`). */
  case class Match(claim_id: String, similarity: Double, claim_label: String)

  /** One Long per LSH bucket: band in the high 32 bits, band key in the low 32 bits. */
  def bucket(band: Int, key: Int): Long = (band.toLong << 32) | (key.toLong & 0xffffffffL)

  /** What Q1/Q2 load once at start-up.
    * lookup: bucket(band, key) -> claim ids that have this key in this band   (the LSH "buckets")
    * claimSets: claim id -> (set of words, label)                      (for the exact Jaccard)
    * Both are small (6K claims), so they are BROADCAST: every executor gets one copy, and each post is matched
    * locally without any shuffle/join. */
  case class Index(model: MinHashLSHModel,
                   lookup: Broadcast[Map[Long, Array[String]]],
                   claimSets: Broadcast[Map[String, (Set[String], String)]])

  def buildIndex(spark: SparkSession, model: MinHashLSHModel, claims: DataFrame, bands: DataFrame): Index = {
    val lookup = bands.select("band", "key", "claim_id").collect()
      .groupBy(r => bucket(r.getInt(0), r.getInt(1))).map { case (k, rows) => k -> rows.map(_.getString(2)) }
    val sets = claims.select("claim_id", "tokens", "label").collect()
      .map(r => r.getString(0) -> (r.getSeq[String](1).toSet, r.getString(2))).toMap
    Index(model, spark.sparkContext.broadcast(lookup), spark.sparkContext.broadcast(sets))
  }

  def loadIndex(spark: SparkSession): Index = {
    val index = buildIndex(spark, MinHashLSHModel.load(ModelPath), spark.read.parquet(ClaimsPath), spark.read.parquet(BandsPath))
    println(s">>> claim index loaded: ${index.claimSets.value.size} claims, ${index.lookup.value.size} LSH buckets")
    index
  }

  /** For one post: band keys -> candidate claims -> exact Jaccard -> best claim (or null if no candidate). */
  def bestMatchUdf(index: Index): UserDefinedFunction = {
    val lookupB = index.lookup
    val setsB = index.claimSets
    udf { (hashes: Seq[Vector], toks: Seq[String]) =>
      val lookup = lookupB.value
      val sets = setsB.value
      val post = toks.toSet
      val candidates = bandKeysOf(hashes).zipWithIndex
        .flatMap { case (k, band) => lookup.getOrElse(bucket(band, k), Array.empty[String]) }.distinct
      if (candidates.isEmpty) null
      else candidates.map { id =>
        val (claim, label) = sets(id)
        val inter = post.count(claim.contains)
        Match(id, math.round(inter.toDouble / (post.size + claim.size - inter) * 1e4) / 1e4, label)   // |A∩B| / |A∪B|
      }.maxBy(_.similarity)
    }
  }

  /** posts (with post_id, text_norm) -> same rows + `match` {claim_id, similarity, claim_label} (null if no candidate)
    * + `matched` (similarity >= minSim). One narrow step per post: no join, no shuffle. */
  def matchPosts(posts: DataFrame, index: Index, minSim: Double): DataFrame = {
    // a post with no usable word gets a dummy token: MinHash needs at least one, and no claim contains it
    val withTokens = posts.withColumn("tokens", tokens(col("text_norm")))
      .withColumn("tokens", when(size(col("tokens")) > 0, col("tokens")).otherwise(array(lit("<empty>"))))
    index.model.transform(hashingTF.transform(withTokens))
      .withColumn("match", bestMatchUdf(index)(col("hashes"), col("tokens")))
      .withColumn("matched", coalesce(col("match.similarity") >= minSim, lit(false)))
      .drop("tokens", "features", "hashes")
  }
}
