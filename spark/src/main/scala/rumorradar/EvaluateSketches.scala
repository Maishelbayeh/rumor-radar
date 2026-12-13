package rumorradar

import java.io.{File, PrintWriter}

import org.apache.spark.ml.linalg.Vector
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.util.HyperLogLogPlusPlusHelper
import org.apache.spark.sql.functions._
import org.apache.spark.util.SizeEstimator
import org.apache.spark.util.sketch.BloomFilter

/** Batch job: every probabilistic data structure of the pipeline against the EXACT method — error, memory, time.
  * Results -> CSV files in evaluation/results; figures: python evaluation/plot_figures.py
  *
  * 1. MinHash LSH (b = 20, r = 4) vs exact Jaccard of every post with every claim (brute force, all pairs)
  *    posts = all ArCOV19 tweets + 1,000 reworded AraFacts claims (like the replayer's burst)
  *    -> recall of the matches (exact Jaccard >= 0.5), pairs compared, time, index memory,
  *       and the "S-curve": P(candidate) per Jaccard bin, measured vs theory 1 - (1 - J^4)^20.
  * 2. HyperLogLog++ (approx_count_distinct) vs countDistinct, n = 1,000 ... 1,000,000 distinct accounts,
  *    for rsd = 0.01 / 0.02 / 0.05 -> relative error, time, memory (registers vs an exact set).
  * 3. Bloom filter vs an exact set, n = 1,000,000 keys, p = 0.1% / 1% / 5%
  *    -> measured false-positive rate vs target, memory, time.
  *
  * Run:  bash spark/submit.sh rumorradar.EvaluateSketches        (needs BuildClaimIndex first)
  * Options: part=all|lsh|hll|bloom   rewordings=1000   seed=2026
  */
object EvaluateSketches {
  val Out = "evaluation/results"

  def main(args: Array[String]): Unit = {
    val opt = Common.parseArgs(args)
    val spark = Common.session("RumorRadar-EvaluateSketches", opt + ("partitions" -> "16"))
    new File(Out).mkdirs()
    val part = opt.getOrElse("part", "all")
    val seed = opt.getOrElse("seed", "2026").toLong
    if (part == "all" || part == "lsh") lsh(spark, opt.getOrElse("rewordings", "1000").toInt, seed)
    if (part == "all" || part == "hll") hll(spark)
    if (part == "all" || part == "bloom") bloom(seed)
    spark.stop()
  }

  // ------------------------------------------------------------------------------------------- helpers
  private def time[T](f: => T): (T, Double) = { val t0 = System.nanoTime(); val r = f; (r, (System.nanoTime() - t0) / 1e9) }

  private def writeCsv(name: String, header: String, rows: Seq[String]): Unit = {
    val w = new PrintWriter(new File(s"$Out/$name"), "UTF-8")
    try { w.println(header); rows.foreach(w.println) } finally w.close()
    println(s">>> wrote $Out/$name")
  }

  // ------------------------------------------------------------------------------------------- 1. LSH
  private val Prefixes = Seq("عاجل: ", "انتشر خبر أن ", "يقولون إن ", "منقول: ", "خبر مؤكد: ", "شاهد قبل الحذف! ")
  private val Suffixes = Seq(" انشروها", " #عاجل", " شاركوا قبل ما ينحذف", " والله العظيم")

  /** Same cheap paraphrase as the replayer's burst (producer/replayer.py reword). */
  private def reword(text: String, rng: scala.util.Random): String = {
    val w = text.split("\\s+").toBuffer
    if (w.size > 6 && rng.nextDouble() < 0.5) w.remove(rng.nextInt(w.size))
    if (w.size > 3 && rng.nextDouble() < 0.5) { val i = rng.nextInt(w.size - 1); val t = w(i); w(i) = w(i + 1); w(i + 1) = t }
    var out = w.mkString(" ")
    if (rng.nextDouble() < 0.6) out = Prefixes(rng.nextInt(Prefixes.size)) + out
    if (rng.nextDouble() < 0.6) out = out + Suffixes(rng.nextInt(Suffixes.size))
    out
  }

  private def lsh(spark: SparkSession, nReworded: Int, seed: Long): Unit = {
    import spark.implicits._
    val index = ClaimMatcher.loadIndex(spark)
    val claimSets: Map[String, Set[String]] = index.claimSets.value.map { case (id, (set, _)) => id -> set }
    val claimArr = claimSets.toArray                                  // for the brute force

    // posts: real tweets + reworded claims (truth = the claim they were made from)
    val tweets = spark.read.option("header", "true").option("sep", "\t").option("multiLine", "true").option("escape", "\"")
      .csv("data/raw/arcov19_rumors/relevant_tweets/*.txt")
      .select(concat(lit("tw_"), col("tweetID")).as("post_id"), col("tweetText").as("text"), lit(null).cast("string").as("source_claim"))
      .where(col("text").isNotNull).dropDuplicates("post_id")
    val rng = new scala.util.Random(seed)
    val rawClaims = spark.read.option("header", "true").option("multiLine", "true").option("escape", "\"")
      .csv("data/raw/arafacts/AraFacts.csv").select("ClaimID", "claim").where(col("claim").isNotNull).collect()
      .filter(r => claimSets.contains(r.getString(0)))
    val reworded = rng.shuffle(rawClaims.toSeq).take(nReworded).zipWithIndex
      .map { case (r, i) => (s"rw_$i", reword(r.getString(1), rng), r.getString(0)) }
      .toDF("post_id", "text", "source_claim")
    val posts = tweets.unionByName(reworded)
      .withColumn("text_norm", ArabicText.normalize(col("text")))
      .withColumn("tokens", ClaimMatcher.tokens(col("text_norm")))
      .where(size(col("tokens")) > 0)
      .cache()
    val nPosts = posts.count()
    println(s">>> LSH evaluation: $nPosts posts x ${claimArr.length} claims = ${nPosts * claimArr.length} pairs for the exact method")

    // EXACT: Jaccard of every post with every claim. Keep the best claim, and count all pairs per Jaccard bin.
    val claimsB = spark.sparkContext.broadcast(claimArr)
    val bins = 20                                                     // bins of width 0.05
    val (exact, exactSec) = time {
      posts.select("post_id", "tokens").as[(String, Seq[String])].mapPartitions { it =>
        val cs = claimsB.value
        it.map { case (id, toks) =>
          val p = toks.toSet
          val hist = new Array[Long](bins)
          var best = ""; var bestJ = 0.0
          cs.foreach { case (cid, c) =>
            val inter = p.count(c.contains)
            val j = inter.toDouble / (p.size + c.size - inter)
            if (j > 0) hist(math.min((j * bins).toInt, bins - 1)) += 1
            if (j > bestJ) { bestJ = j; best = cid }
          }
          (id, best, bestJ, hist.toSeq)
        }
      }.toDF("post_id", "exact_claim", "exact_sim", "hist").cache().tap(_.count())
    }

    // LSH: the same banding code as Q1 (ClaimMatcher), and we also count how many candidates each post gets.
    val hashed = index.model.transform(ClaimMatcher.hashingTF.transform(posts))
    val lookupB = index.lookup
    val setsB = spark.sparkContext.broadcast(claimSets)
    val (lshRes, lshSec) = time {
      hashed.select("post_id", "hashes", "tokens").as[(String, Seq[Vector], Seq[String])].mapPartitions { it =>
        val lookup = lookupB.value; val sets = setsB.value
        it.map { case (id, hs, toks) =>
          val p = toks.toSet
          val cands = ClaimMatcher.bandKeysOf(hs).zipWithIndex
            .flatMap { case (k, band) => lookup.getOrElse(ClaimMatcher.bucket(band, k), Array.empty[String]) }.distinct
          val hist = new Array[Long](bins)
          var best = ""; var bestJ = 0.0
          cands.foreach { cid =>
            val c = sets(cid); val inter = p.count(c.contains)
            val j = inter.toDouble / (p.size + c.size - inter)
            if (j > 0) hist(math.min((j * bins).toInt, bins - 1)) += 1
            if (j > bestJ) { bestJ = j; best = cid }
          }
          (id, cands.size, best, bestJ, hist.toSeq)
        }
      }.toDF("post_id", "candidates", "lsh_claim", "lsh_sim", "cand_hist").cache().tap(_.count())
    }

    val joined = exact.join(lshRes, "post_id").join(posts.select("post_id", "source_claim"), "post_id").cache()
    val minSim = 0.5
    def stats(df: DataFrame, name: String): String = {
      val r = df.agg(
        count(lit(1)),
        sum((col("exact_sim") >= minSim).cast("long")),                                       // true matches
        sum((col("exact_sim") >= minSim && col("lsh_sim") >= minSim).cast("long")),           // found by LSH
        sum((col("lsh_sim") >= minSim).cast("long")),                                         // LSH says match
        sum((col("lsh_sim") >= minSim && col("lsh_claim") === col("exact_claim")).cast("long")),
        avg("candidates")).head()
      val (n, truth, found, said, same, cand) = (r.getLong(0), r.getLong(1), r.getLong(2), r.getLong(3), r.getLong(4), r.getDouble(5))
      val recall = if (truth == 0) 0.0 else found.toDouble / truth
      val precision = if (said == 0) 1.0 else found.toDouble / said     // LSH computes the exact Jaccard of candidates
      println(f">>> [$name] posts $n | exact matches (J >= $minSim) $truth | LSH found $found -> recall $recall%.3f, precision $precision%.3f | " +
        f"same claim as exact $same | avg candidates per post $cand%.1f of ${claimArr.length}")
      f"$name,$n,$truth,$found,$recall%.4f,$precision%.4f,$same,$cand%.2f,${claimArr.length}"
    }
    val rows = Seq(stats(joined, "all"), stats(joined.where(col("source_claim").isNull), "tweets"),
      stats(joined.where(col("source_claim").isNotNull), "reworded"))
    val rewordedOwn = joined.where(col("source_claim").isNotNull)
      .agg(avg((col("lsh_claim") === col("source_claim") && col("lsh_sim") >= minSim).cast("double"))).head().getDouble(0)
    println(f">>> reworded claims matched back to the claim they came from: ${rewordedOwn * 100}%.1f%%")

    val pairsExact = nPosts * claimArr.length
    val pairsLsh = joined.agg(sum("candidates")).head().getLong(0)
    val lshIndexBytes = SizeEstimator.estimate(index.lookup.value)
    val claimSetsBytes = SizeEstimator.estimate(claimSets)
    writeCsv("lsh_vs_exact.csv",
      "subset,posts,exact_matches,lsh_found,recall,precision,same_claim,avg_candidates,claims",
      rows)
    writeCsv("lsh_cost.csv", "method,pairs_compared,seconds,posts_per_second,memory_bytes",
      Seq(f"exact,$pairsExact,$exactSec%.2f,${nPosts / exactSec}%.0f,$claimSetsBytes",
        f"lsh,$pairsLsh,$lshSec%.2f,${nPosts / lshSec}%.0f,${claimSetsBytes + lshIndexBytes}"))
    println(f">>> exact: $pairsExact pairs in $exactSec%.1f s | LSH: $pairsLsh pairs in $lshSec%.1f s " +
      f"(${pairsExact.toDouble / pairsLsh}%.0fx fewer) | LSH index ${lshIndexBytes / 1e6}%.1f MB on top of the claim sets ${claimSetsBytes / 1e6}%.1f MB")

    // S-curve: of all post-claim pairs in a Jaccard bin, which fraction became an LSH candidate?
    val all = joined.select("hist").as[Seq[Long]].collect().foldLeft(new Array[Long](bins)) { (a, h) => h.indices.foreach(i => a(i) += h(i)); a }
    val cand = joined.select("cand_hist").as[Seq[Long]].collect().foldLeft(new Array[Long](bins)) { (a, h) => h.indices.foreach(i => a(i) += h(i)); a }
    val curve = (0 until bins).map { i =>
      val mid = (i + 0.5) / bins
      val theory = 1 - math.pow(1 - math.pow(mid, ClaimMatcher.RowsPerBand), ClaimMatcher.Bands)
      val measured = if (all(i) == 0) Double.NaN else cand(i).toDouble / all(i)
      f"${i.toDouble / bins}%.2f,${(i + 1).toDouble / bins}%.2f,${all(i)},${cand(i)},$measured%.4f,$theory%.4f"
    }
    writeCsv("lsh_scurve.csv", "j_from,j_to,pairs,candidate_pairs,measured_p_candidate,theory_p_candidate", curve)
  }

  // ------------------------------------------------------------------------------------------- 2. HyperLogLog
  private def hll(spark: SparkSession): Unit = {
    val rows = for {
      n <- Seq(1000L, 10000L, 100000L, 1000000L)
      rsd <- Seq(0.01, 0.02, 0.05)
    } yield {
      // 3 posts per account on average (shares), so distinct < rows, like the real stream
      val df = spark.range(n * 3).select(concat(lit("acc_"), (col("id") % n).cast("string")).as("author_id")).cache()
      df.count()
      val (exact, exactSec) = time(df.agg(countDistinct("author_id")).head().getLong(0))
      val (approx, approxSec) = time(df.agg(approx_count_distinct("author_id", rsd)).head().getLong(0))
      val err = (approx - exact).toDouble / exact
      val hllBytes = new HyperLogLogPlusPlusHelper(rsd).numWords * 8L                    // the registers Spark keeps per group
      val exactBytes = SizeEstimator.estimate(new java.util.HashSet[String](
        java.util.Arrays.asList(df.limit(math.min(n, 100000L).toInt).distinct().collect().map(_.getString(0)): _*)))
      val exactBytesFull = (exactBytes.toDouble * n / math.min(n, 100000L)).toLong   // > 100K: scaled from 100K
      val m = 1L << math.ceil(2 * math.log(1.106 / rsd) / math.log(2)).toInt
      println(f">>> HLL n=$n%8d rsd=$rsd%.2f m=$m%5d | exact $exact%8d (${exactSec * 1000}%6.0f ms, ${exactBytesFull / 1e6}%7.2f MB) | " +
        f"approx $approx%8d (${approxSec * 1000}%6.0f ms, ${hllBytes / 1e3}%5.1f KB) | error ${err * 100}%+.2f%% (expected ±${1.04 / math.sqrt(m) * 100}%.2f%%)")
      df.unpersist()
      f"$n,$rsd,$m,$exact,$approx,$err%.5f,${1.04 / math.sqrt(m)}%.5f,${exactSec * 1000}%.1f,${approxSec * 1000}%.1f,$exactBytesFull,$hllBytes"
    }
    writeCsv("hll_vs_exact.csv",
      "distinct,rsd,registers,exact,approx,rel_error,expected_std_error,exact_ms,approx_ms,exact_bytes,hll_bytes", rows)
  }

  // ------------------------------------------------------------------------------------------- 3. Bloom filter
  private def bloom(seed: Long): Unit = {
    val n = 1000000
    val rng = new scala.util.Random(seed)
    val inserted = Array.fill(n)(rng.nextLong())
    val others = Array.fill(n)(rng.nextLong())                        // (almost surely) never inserted
    val rows = Seq(0.001, 0.01, 0.05).map { p =>
      val bf = BloomFilter.create(n, p)
      val (_, putSec) = time(inserted.foreach(bf.putLong))
      val (fp, querySec) = time(others.count(bf.mightContainLong))
      val missed = inserted.count(k => !bf.mightContainLong(k))       // must be 0: no false negatives
      val exact = new java.util.HashSet[java.lang.Long](n * 2)
      val (_, exactPutSec) = time(inserted.foreach(k => exact.add(k)))
      val (efp, exactQuerySec) = time(others.count(k => exact.contains(k)))
      val exactBytes = SizeEstimator.estimate(exact)
      val m = RepostFilter.optimalBits(n, p); val k = RepostFilter.optimalK(m, n)
      val fpr = fp.toDouble / n
      println(f">>> Bloom n=$n p=$p%.3f m=$m bits k=$k | measured FPR ${fpr * 100}%.3f%% | false negatives $missed | " +
        f"${bf.bitSize() / 8 / 1e6}%.2f MB vs exact set ${exactBytes / 1e6}%.1f MB | put+query ${(putSec + querySec) * 1000}%.0f ms vs ${(exactPutSec + exactQuerySec) * 1000}%.0f ms")
      f"$n,$p,$m,$k,${bf.bitSize()},$fp,$fpr%.6f,$missed,$efp,${bf.bitSize() / 8},$exactBytes,${putSec * 1000}%.1f,${querySec * 1000}%.1f,${exactPutSec * 1000}%.1f,${exactQuerySec * 1000}%.1f"
    }
    writeCsv("bloom_vs_exact.csv",
      "n,target_fpr,m_bits_formula,k,m_bits_spark,false_positives,measured_fpr,false_negatives,exact_false_positives,bloom_bytes,exact_bytes,bloom_put_ms,bloom_query_ms,exact_put_ms,exact_query_ms",
      rows)
  }

  private implicit class Tap[T](val x: T) extends AnyVal { def tap(f: T => Any): T = { f(x); x } }
}
