// Check the post status written by Q1 (known_rumor / likely_rumor / unknown).
// Run: docker exec -i rr-mongodb mongosh rumor_radar --quiet < evaluation/check_status.js

print("== posts per status");
db.posts.aggregate([{ $group: { _id: "$status", posts: { $sum: 1 }, avg_prob: { $avg: "$rumor_prob" } } }, { $sort: { posts: -1 } }]).forEach(r => printjson(r));

print("\n== rule check: known_rumor must have a match and no rumor_prob; the others must have rumor_prob");
print("known_rumor without match      :", db.posts.countDocuments({ status: "known_rumor", "match.similarity": { $not: { $gte: 0.5 } } }));
print("known_rumor with rumor_prob    :", db.posts.countDocuments({ status: "known_rumor", rumor_prob: { $ne: null } }));
print("likely_rumor with prob < 0.7   :", db.posts.countDocuments({ status: "likely_rumor", rumor_prob: { $lt: 0.7 } }));
print("unknown/likely without prob    :", db.posts.countDocuments({ status: { $in: ["unknown", "likely_rumor"] }, rumor_prob: null }));

print("\n== likely_rumor vs ground truth (truth is for evaluation only; the pipeline never reads it)");
db.posts.aggregate([{ $match: { status: "likely_rumor" } }, { $group: { _id: "$truth.label", posts: { $sum: 1 } } }, { $sort: { posts: -1 } }]).forEach(r => printjson(r));

print("\n== 5 likely_rumor examples (highest probability)");
db.posts.find({ status: "likely_rumor" }, { _id: 0, rumor_prob: 1, "truth.label": 1, text: 1 }).sort({ rumor_prob: -1 }).limit(5).toArray().forEach(p => print(p.rumor_prob, p.truth && p.truth.label, "|", p.text.substring(0, 90).replace(/\n/g, " ")));
