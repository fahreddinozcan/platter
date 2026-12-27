// Reviews: what the guests say, in MongoDB.
import { createServer } from "node:http";
import { MongoClient } from "mongodb";

const mongo = new MongoClient(process.env.MONGODB, { serverSelectionTimeoutMS: 3000 });
const reviews = mongo.db().collection("reviews");
const say = (res, status, v) => { res.writeHead(status, { "content-type": "application/json" }); res.end(JSON.stringify(v)); };

createServer(async (req, res) => {
  try {
    if (req.url === "/health") { await mongo.db().command({ ping: 1 }); return say(res, 200, { ok: true }); }
    if (req.method === "POST") {
      let body = "";
      for await (const part of req) { body += part; if (body.length > 4096) return say(res, 413, { error: "too long" }); }
      let r;
      try { r = JSON.parse(body); } catch { return say(res, 400, { error: "not JSON" }); }
      const stars = Number(r.stars);
      if (!r.order || !r.dish || !Number.isInteger(stars) || stars < 1 || stars > 5) return say(res, 400, { error: "order, dish and 1 to 5 stars are needed" });
      await reviews.updateOne({ _id: String(r.order) }, { $set: { dish: String(r.dish), customer: String(r.customer || ""), stars, at: new Date() } }, { upsert: true });
      console.log(`${stars} stars for ${r.dish}`);
      return say(res, 201, { ok: true });
    }
    say(res, 200, await reviews.find().sort({ at: -1 }).limit(60).toArray());
  } catch (e) {
    console.log(e.message);
    say(res, 503, { error: "no reviews now" });
  }
}).listen(8000, () => console.log("reviews are ready"));
