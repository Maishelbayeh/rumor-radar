// Check LSH matches stored by Q1 in MongoDB.
// Run: docker exec -i rr-mongodb mongosh rumor_radar --quiet < evaluation/check_matches.js
const n = db.posts.countDocuments();
print("posts:", n);
// 1) bursts: is the matched claim the one we reworded?
db.posts.aggregate([{$match:{type:"burst"}},{$group:{_id:"$truth.claim", n:{$sum:1},
  matched:{$sum:{$cond:["$matched",1,0]}}, correct:{$sum:{$cond:[{$and:["$matched",{$eq:["$match.claim_id","$truth.claim"]}]},1,0]}},
  avg_sim:{$avg:"$match.similarity"}, min_sim:{$min:"$match.similarity"}}}]).forEach(r=>printjson(r));
// 2) normal ArCOV19 posts (originals only, no shares)
const orig = db.posts.countDocuments({type:"post"}), m = db.posts.countDocuments({type:"post", matched:true});
const cand = db.posts.countDocuments({type:"post", match:{$ne:null}});
print(`arcov19 originals: ${orig} | have LSH candidate: ${cand} | matched (>=0.5): ${m}`);
// 3) look at distinct matched originals with the claim text
db.posts.aggregate([{$match:{type:"post", matched:true}},{$group:{_id:"$text_norm", c:{$first:"$match"}}},{$sample:{size:8}},
  {$lookup:{from:"claims", localField:"c.claim_id", foreignField:"_id", as:"cl"}}]).forEach(r=>{
  print("--- sim", r.c.similarity, r.c.claim_id, r.c.claim_label);
  print("POST : " + r._id.slice(0,120)); print("CLAIM: " + (r.cl[0]? r.cl[0].claim.slice(0,120) : "?"));});
print("distinct matched original texts:", db.posts.distinct("text_norm",{type:"post",matched:true}).length);
