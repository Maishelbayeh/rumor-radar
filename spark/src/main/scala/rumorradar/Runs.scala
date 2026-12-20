package rumorradar

import java.util.Date

import com.mongodb.client.model.{FindOneAndDeleteOptions, Indexes, ReplaceOptions, UpdateOptions}
import org.bson.Document

/** A RUN = one live session of the streaming system. Every run writes to its OWN MongoDB collections:
  *   run r7 -> posts_r7, claim_windows_r7, alerts_r7, q1_batches_r7, q2_batches_r7, insights_r7
  * and has its own Spark checkpoint folder checkpoints/r7 (Kafka offsets, Q2 window state, Bloom filter).
  *
  * Why: a new run starts from zero (no old counts inside the windows, an empty Bloom filter), and the old runs stay
  * in MongoDB, so the dashboard can still open them and compare.
  *
  * Collection `runs`:     {_id: "r7", number: 7, started_at, heartbeat_at, ended_at, status: "running" | "ended"}
  * Collection `requests`: {_id: "new_run"} or {_id: "analyse"}  written by the dashboard buttons, taken by RunAll
  */
object Runs {
  val StreamCollections: Seq[String] = Seq("posts", "claim_windows", "alerts", "q1_batches", "q2_batches", "insights")

  /** Collection name inside this run. Without a run (Q1Ingest or Q2Windows started alone) the plain name is used. */
  def coll(opt: Map[String, String], name: String): String = name + opt.get("run").map("_" + _).getOrElse("")

  /** Folder of the Spark checkpoints of this run. */
  def checkpoints(opt: Map[String, String]): String = "checkpoints" + opt.get("run").map("/" + _).getOrElse("")

  /** The newest run, if there is one. */
  def latest(uri: String): Option[String] =
    Option(MongoSide.collection(uri, "runs").find().sort(new Document("number", -1)).first()).map(_.getString("_id"))

  /** Create the next run: its collections, the indexes the dashboard needs, and its document in `runs`. */
  def create(uri: String): String = {
    val number = latest(uri).map(_.drop(1).toInt + 1).getOrElse(1)
    val id = s"r$number"
    def c(name: String) = MongoSide.collection(uri, s"${name}_$id")
    c("posts").createIndex(Indexes.descending("processed_at"))                          // latest decisions
    c("posts").createIndex(Indexes.ascending("match.claim_id", "processed_at"))         // posts of one claim
    c("claim_windows").createIndex(Indexes.ascending("claim_id", "window_start"))       // spread curve of one claim
    c("claim_windows").createIndex(Indexes.descending("window_start", "accounts"))      // spreading now
    c("alerts").createIndex(Indexes.descending("alerted_at"))
    c("q1_batches").createIndex(Indexes.descending("at"))
    c("q2_batches").createIndex(Indexes.descending("at"))
    // a run whose Spark was killed could not end itself: close it at its last heartbeat
    MongoSide.collection(uri, "runs").find(new Document("status", "running")).forEach { (r: Document) =>
      set(uri, r.getString("_id"), "status" -> "ended", "ended_at" -> r.getDate("heartbeat_at"))
    }
    val now = new Date()
    MongoSide.collection(uri, "runs").replaceOne(new Document("_id", id),
      new Document("_id", id).append("number", number).append("started_at", now).append("heartbeat_at", now)
        .append("status", "running"), new ReplaceOptions().upsert(true))
    println(s">>> RUN $id: new collections ${StreamCollections.map(n => s"${n}_$id").mkString(", ")}")
    id
  }

  def set(uri: String, id: String, fields: (String, Any)*): Unit = {
    val doc = new Document()
    fields.foreach { case (k, v) => doc.append(k, v) }
    MongoSide.collection(uri, "runs").updateOne(new Document("_id", id), new Document("$set", doc), new UpdateOptions())
  }

  /** The dashboard shows "Spark is live" while this is recent. */
  def heartbeat(uri: String, id: String): Unit = set(uri, id, "heartbeat_at" -> new Date(), "status" -> "running")

  def end(uri: String, id: String): Unit = set(uri, id, "ended_at" -> new Date(), "status" -> "ended")

  /** True if the dashboard asked for `action`; the request is removed, so it is done once. */
  def requested(uri: String, action: String): Boolean =
    MongoSide.collection(uri, "requests").findOneAndDelete(new Document("_id", action), new FindOneAndDeleteOptions()) != null
}
