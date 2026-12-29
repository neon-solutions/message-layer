import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { WebSocket } from "ws";
import { createPgliteDatabase, createPostgresDatabase } from "../src/db.js";
import { MessageLayer } from "../src/service.js";
import { attachWebSocketServer } from "../src/ws.js";
import { bootstrapOrg, principalFor } from "../tests/helpers/harness.js";

const setting = (name: string, fallback: number, min: number) => {
  const value = Number(process.env[name] ?? fallback);
  assert(Number.isSafeInteger(value) && value >= min, `${name} must be an integer >= ${min}`);
  return value;
};
const history = setting("BENCH_HISTORY", 1000, 200);
const samples = setting("BENCH_SAMPLES", 50, 1);
const readers = setting("BENCH_READERS", 8, 1);
const warmup = 5;

async function measure(name: string, run: () => Promise<void>, units = 1) {
  for (let i = 0; i < warmup; i++) await run();
  const timings: number[] = [];
  for (let i = 0; i < samples; i++) {
    const start = performance.now();
    await run();
    timings.push(performance.now() - start);
  }
  timings.sort((a, b) => a - b);
  const percentile = (p: number) => Number(timings[Math.ceil(p * samples) - 1].toFixed(3));
  console.log(JSON.stringify({
    name, p50Ms: percentile(0.50), p95Ms: percentile(0.95), p99Ms: percentile(0.99),
    unitsPerSecond: Math.round(units * samples * 1000 / timings.reduce((a, b) => a + b)),
  }));
}

async function frame(client: WebSocket, type: string) {
  const [raw] = await once(client, "message", { signal: AbortSignal.timeout(10_000) });
  const message = JSON.parse(raw.toString());
  assert.equal(message.type, type);
  return message;
}

const url = process.env.BENCH_POSTGRES_URL;
const db = url ? await createPostgresDatabase(url) : await createPgliteDatabase();
const service = new MessageLayer(db);
const http = createServer();
const sockets = attachWebSocketServer(http, service, service.bus);
const clients: WebSocket[] = [];

try {
  console.log(JSON.stringify({ node: process.version, adapter: db.adapter, history, samples, warmup, readers }));
  const { admin, orgId } = await bootstrapOrg(service, "Messaging benchmark");
  const streamId = await service.createChannel(admin, "bench", "private");
  await service.createGrant(admin, admin.actorId, "channel", streamId, "message:append");
  const part = { type: "text" as const, payload: { text: "x".repeat(128) } };
  const input = { streamId, streamType: "channel" as const, parts: [part] };
  let seq = 0;
  const append = (parts = input.parts) =>
    service.appendMessage(admin, { ...input, parts, idempotencyKey: String(++seq) });
  for (let i = 0; i < history; i++) await append();

  await measure("append", async () => {
    assert.equal((await append()).streamSeq, seq);
  });
  await measure("retry", async () => {
    const retry = await service.appendMessage(admin, { ...input, idempotencyKey: "1" });
    assert(retry.idempotent && retry.streamSeq === 1);
  });
  await measure("burst-8", async () => {
    const writes = await Promise.all(Array.from({ length: 8 }, () => append()));
    assert.deepEqual(writes.map((w) => w.streamSeq).sort((a, b) => a - b),
      Array.from({ length: 8 }, (_, i) => seq - 7 + i));
  }, 8);
  await measure("list-50", async () => {
    const page = await service.listMessages(admin, streamId, { afterSeq: seq - 50 });
    assert.equal(page.length, 50);
    assert.equal(page[49].streamSeq, seq);
    assert.deepEqual(page[0].parts[0].payload, part.payload);
  }, 50);
  await measure("inbox-50", async () => {
    const page = await service.queryMessages(admin, { order: "desc", limit: 50 });
    assert.equal(page.messages.length, 50);
    assert.equal(page.messages[0].streamSeq, seq);
    assert(page.hasMore);
  }, 50);
  await measure("replay-200", async () => {
    const events = await service.subscribe(admin, streamId, { fromSeq: seq - 200 });
    assert.equal(events.length, 200);
    assert.equal(events[199].streamSeq, seq);
  }, 200);
  await service.updateCursor(admin, streamId, seq - 10, seq - 20);
  await measure("unread", async () => {
    assert.equal((await service.getUnreadSummary(admin)).totalUnread, 10);
  });
  await measure("audit-tail-20", async () => {
    const audit = await service.auditRows(orgId, { limit: 20 });
    assert.equal(audit.length, 20);
    assert.equal(audit[19].eventType, "cursor.updated");
  }, 20);
  const parts = Array.from({ length: 64 }, (_, index) => ({ ...part, payload: { text: String(index) } }));
  await measure("append-64-parts", async () => {
    assert.equal((await append(parts)).streamSeq, seq);
  });
  const [last] = await service.listMessages(admin, streamId, { afterSeq: seq - 1 });
  assert.deepEqual(last.parts.map((p) => p.payload), parts.map((p) => p.payload));

  http.listen(0, "127.0.0.1");
  await once(http, "listening");
  const address = http.address();
  assert(address && typeof address !== "string");
  for (let i = 0; i < readers; i++) {
    const reader = await principalFor(service, orgId, `reader-${i}`);
    await service.addChannelMember(admin, streamId, reader.actorId);
    clients.push(new WebSocket(`ws://127.0.0.1:${address.port}/v1/ws`, {
      headers: { "x-principal": JSON.stringify(reader) },
    }));
    await frame(clients[i], "welcome");
  }
  await Promise.all(clients.map(async (client) => {
    client.send(JSON.stringify({ type: "subscribe", streamId, fromSeq: seq }));
    assert.equal((await frame(client, "subscribed")).lastSeq, seq);
  }));
  await measure("append-to-last-reader", async () => {
    const received = clients.map((client) => frame(client, "event"));
    const [written, frames] = await Promise.all([append(), Promise.all(received)]);
    for (const { event } of frames) {
      assert.equal(event.payload.messageId, written.messageId);
      assert.equal(event.streamSeq, seq);
    }
  });
  assert((await service.verifyAuditChain(orgId)).valid);
} finally {
  for (const client of clients) client.terminate();
  await sockets.close();
  if (http.listening) await new Promise<void>((resolve) => http.close(() => resolve()));
  await service.dispose();
  await db.close?.();
}
