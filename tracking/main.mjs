// Tracking: where is each courier now? From Redis.
import { createServer } from "node:http";
import { createClient } from "redis";

const redis = createClient({ url: "redis://" + process.env.REDIS });
redis.on("error", (e) => console.log("redis:", e.message));
await redis.connect();
createServer(async (req, res) => {
  try {
    if (req.url === "/health") { res.writeHead(redis.isReady ? 200 : 503); return res.end(); }
    const all = Object.values(await redis.hGetAll("couriers")).map((v) => JSON.parse(v)).sort((a, b) => a.name.localeCompare(b.name));
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(all));
  } catch (e) {
    console.log(e.message);
    res.writeHead(503, { "content-type": "application/json" });
    res.end('{"error":"nobody knows now"}');
  }
}).listen(8000, () => console.log("tracking is ready"));
