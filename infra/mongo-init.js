// Creates the collections, the indexes the dashboard relies on, and the default settings.
// Runs automatically the first time the MongoDB container starts (empty volume).
// Safe to run again by hand:  docker exec -i rr-mongodb mongosh rumor_radar < infra/mongo-init.js
db = db.getSiblingDB("rumor_radar");

// Schema (what is embedded, what is referenced):
//   claims         one document per known claim (AraFacts): text, label, source, debunk link.       _id = claim_id
//   posts          one document per post; its match is EMBEDDED: {claim_id, similarity, claim_label}, plus
//                  status and rumor_prob. The claim itself is REFERENCED by claim_id (6,222 claims, shared by
//                  many posts: copying the text into every post would waste space and go stale).       _id = post_id
//   claim_windows  Q2 output: one document per (claim, 10-min window): posts, accounts (HLL), alert.  _id = claim|start
//   alerts         one document per alert (claim, window, accounts)
//   q1_batches, q2_batches   one metrics document per micro-batch (throughput, latency)
//   insights       results of the Spark SQL batch job (BatchAnalytics), one document per question
//   runs           one document per live run. A run rN has its OWN posts_rN, claim_windows_rN, alerts_rN, q1_batches_rN,
//                  q2_batches_rN, insights_rN; Spark creates them with the same indexes (Runs.scala)
//   model_words    weight of every word in the rumor model (EvaluateModel), for the explanation in the dashboard
//   settings       thresholds the dashboard changes while the stream runs
["claims", "posts", "claim_windows", "alerts", "q1_batches", "q2_batches", "insights", "settings"].forEach(function (c) {
  if (!db.getCollectionNames().includes(c)) db.createCollection(c);
});

// "Spread curve of claim X": filter by claim_id, sort by window_start  (dashboard, Live spread tab)
db.claim_windows.createIndex({ claim_id: 1, window_start: 1 }, { unique: true });
// "Which claims are spreading right now": the newest windows, most accounts first
db.claim_windows.createIndex({ window_start: -1, accounts: -1 });
// "Check a post": the dashboard publishes a post and polls for it by _id (= post_id, indexed by default)
// "Latest decisions" and status counts of the last minutes
db.posts.createIndex({ processed_at: -1 });
db.alerts.createIndex({ alerted_at: -1 });
db.q1_batches.createIndex({ at: -1 });
db.q2_batches.createIndex({ at: -1 });

// Default thresholds (the dashboard sliders overwrite them; Q1 and Q2 read them at every micro-batch)
db.settings.updateOne({ _id: "pipeline" }, { $setOnInsert: { min_similarity: 0.5, likely_rumor: 0.7 } }, { upsert: true });
db.settings.updateOne({ _id: "alerts" }, { $setOnInsert: { alert_accounts: 50 } }, { upsert: true });
print("rumor_radar: collections, indexes and default settings ready");
