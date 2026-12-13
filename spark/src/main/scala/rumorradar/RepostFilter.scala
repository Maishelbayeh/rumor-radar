package rumorradar

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream, File, FileInputStream, FileOutputStream}
import java.nio.file.{Files, StandardCopyOption}

import org.apache.spark.util.sketch.BloomFilter

/** Bloom filter that finds REPOSTS: the same account posting the same (normalized) text again.
  *
  * Why: a repeated post adds no new information, but without this filter it goes through the expensive steps again
  * (LSH matching, rumor model) and is counted again by Q2. Keeping every (account, text) pair we have seen in an
  * exact set grows without limit; the Bloom filter answers "seen before?" in a FIXED amount of memory.
  *
  * Key = xxhash64(author_id, text_norm), computed by Spark on the executors (one Long per post).
  * Shares by OTHER accounts have a different author_id, so they are never dropped: Q2 counts exactly those as spread.
  *
  * Parameters from the error we accept (false positive = a new post wrongly called a repost):
  *   n = 1,000,000 posts,  p = 1%
  *   m = -n · ln p / (ln 2)^2 = 1,000,000 · 4.605 / 0.4805 = 9,585,059 bits ≈ 1.2 MB
  *   k = (m / n) · ln 2 = 9.585 · 0.693 = 6.64 -> 7 hash functions
  * Spark's BloomFilter.create(n, p) uses exactly these two formulas (and rounds m up to a multiple of 64 bits).
  * No false negatives: a real repost is always caught.
  *
  * Restart safety: the filter lives in driver memory and is saved after every micro-batch in two files:
  *   <path>.bin       state AFTER the last finished batch (+ that batch id)
  *   <path>.prev.bin  state BEFORE it
  * If Spark crashes after we saved batch b but before it committed b, batch b runs again; we then load the
  * .prev file, so the posts of batch b are not wrongly called reposts of themselves.
  */
class RepostFilter(path: String, expectedItems: Long, fpp: Double) {
  private val current = new File(path + ".bin")
  private val previous = new File(path + ".prev.bin")

  private var bloom: BloomFilter = BloomFilter.create(expectedItems, fpp)
  private var lastBatch: Long = -1L
  private var loaded = false

  def bitSize: Long = bloom.bitSize()
  def numHashes: Int = RepostFilter.optimalK(bitSize, expectedItems)

  /** Keys of one micro-batch, in order -> for each: true if seen before (a repost). Adds all keys. */
  def check(batchId: Long, keys: Seq[Long]): Seq[Boolean] = {
    if (!loaded) { restore(batchId); loaded = true }
    keys.map { k =>
      val seen = bloom.mightContainLong(k)
      bloom.putLong(k)                 // a repost of a post in the SAME batch is caught too
      seen
    }
  }

  /** Call after the batch was written: current -> previous, new state -> current. */
  def save(batchId: Long): Unit = {
    current.getParentFile.mkdirs()
    if (current.exists()) Files.copy(current.toPath, previous.toPath, StandardCopyOption.REPLACE_EXISTING)
    val tmp = new File(path + ".tmp")
    val out = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(tmp)))
    try { out.writeLong(batchId); bloom.writeTo(out) } finally out.close()
    Files.move(tmp.toPath, current.toPath, StandardCopyOption.REPLACE_EXISTING)
    lastBatch = batchId
  }

  private def read(f: File): Option[(Long, BloomFilter)] =
    if (!f.exists()) None
    else {
      val in = new DataInputStream(new BufferedInputStream(new FileInputStream(f)))
      try Some(in.readLong() -> BloomFilter.readFrom(in)) finally in.close()
    }

  /** First batch after start: use the saved state that does NOT already contain this batch. */
  private def restore(firstBatch: Long): Unit = {
    val chosen = read(current) match {
      case Some((b, f)) if b < firstBatch => Some((b, f, "current"))
      case Some(_) => read(previous).map { case (b, f) => (b, f, "previous (batch is being re-run)") }
      case None => None
    }
    chosen.foreach { case (b, f, which) =>
      bloom = f; lastBatch = b
      println(s">>> repost filter restored from $which state after batch $b")
    }
  }
}

object RepostFilter {
  /** m = -n ln p / (ln 2)^2 */
  def optimalBits(n: Long, p: Double): Long = math.ceil(-n * math.log(p) / (math.log(2) * math.log(2))).toLong
  /** k = (m / n) ln 2 */
  def optimalK(m: Long, n: Long): Int = math.max(1, math.round(m.toDouble / n * math.log(2)).toInt)
}
