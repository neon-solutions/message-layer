import assert from "node:assert/strict";
import { InProcessEventBus } from "../src/event-bus.js";
import type { DomainEvent } from "../src/types.js";

// Two plugin listeners see every event. Eight connections follow the active stream.
for (const streams of [1, 100, 1_000, 10_000]) {
  const bus = new InProcessEventBus();
  let received = 0;
  const count = () => { received++; };
  bus.subscribe(count);
  for (let i = 0; i < streams; i++) {
    for (let j = 0; j < 8; j++) bus.subscribe(count, { orgId: "org", streamId: String(i) });
  }
  bus.subscribe(count, { orgId: "org" });
  const event: DomainEvent = {
    type: "message.appended", orgId: "org", streamId: String(streams - 1),
    streamSeq: 1, createdAt: new Date().toISOString(), payload: { messageId: "one" },
  };
  const samples = 50;
  const batch = 100;
  const times: number[] = [];
  for (let i = 0; i < samples + 5; i++) {
    const start = performance.now();
    for (let j = 0; j < batch; j++) bus.publish(event);
    if (i >= 5) times.push((performance.now() - start) * 1000 / batch);
  }
  assert.equal(received, (samples + 5) * batch * 10);
  times.sort((a, b) => a - b);
  console.log(JSON.stringify({ streams, subscriptions: bus.listenerCount(),
    p50Us: times[24], p95Us: times[47] }));
}
