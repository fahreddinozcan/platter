// Couriers: five of them collect cooked orders and drive them to the guest. Where they are lies in Redis.
import { createServer } from "node:http";
import { setTimeout as wait } from "node:timers/promises";
import amqp from "amqplib";
import { createClient } from "redis";

const redis = createClient({ url: "redis://" + process.env.REDIS });
redis.on("error", (e) => console.log("redis:", e.message));
await redis.connect();
const home = { x: 50, y: 50 };
const free = ["Mia", "Noah", "Ela", "Finn", "Zoe"];
const names = free.length;
for (const name of free) await redis.hSet("couriers", name, JSON.stringify({ name, ...home, order: "", icon: "" }));

async function drive(channel, message) {
  const order = JSON.parse(message.content);
  const name = free.shift();
  const say = (key) => channel.publish("platter", key, Buffer.from(JSON.stringify({ ...order, courier: name })), { persistent: true });
  const to = { x: 8 + Math.random() * 84, y: 12 + Math.random() * 76 };
  const at = (part, busy) => redis.hSet("couriers", name, JSON.stringify({
    name, x: home.x + (to.x - home.x) * part, y: home.y + (to.y - home.y) * part, order: busy ? order.id : "", icon: busy ? order.icon : "" }));
  try {
    console.log(`${name} takes ${order.dish} to ${order.customer} (${order.id})`);
    say("order.collected");
    for (let i = 1; i <= 16; i++) { await at(i / 16, true); await wait(250); }
    say("order.delivered");
    channel.ack(message);
    for (let i = 7; i >= 0; i--) { await at(i / 8, false); await wait(200); }
  } finally {
    free.push(name);
  }
}

async function work() {
  const link = await amqp.connect(process.env.RABBITMQ);
  const ended = new Promise((resolve) => link.on("close", resolve));
  link.on("error", (e) => console.log("rabbitmq:", e.message));
  const channel = await link.createChannel();
  channel.on("error", () => link.close().catch(() => {}));
  await channel.assertExchange("platter", "topic", { durable: true });
  await channel.assertQueue("couriers", { durable: true });
  await channel.bindQueue("couriers", "platter", "order.cooked");
  await channel.prefetch(names);
  await channel.consume("couriers", async (message) => {
    if (!message) return;
    while (!free.length) await wait(100);
    drive(channel, message).catch((e) => console.log("a drive failed:", e.message));
  });
  console.log("couriers are ready");
  await ended;
}

createServer((_, res) => { res.writeHead(redis.isReady ? 200 : 503); res.end(); }).listen(8000);
for (;;) {
  try { await work(); } catch (e) { console.log("waiting for RabbitMQ:", e.message); }
  await wait(2000);
}
