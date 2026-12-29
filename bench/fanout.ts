import assert from "node:assert/strict";
import { InProcessEventBus } from "../src/event-bus.js";
import type { DomainEvent } from "../src/types.js";

const samples = 50;
const batch = 100;
const warmups = 5;

// Two plugins and eight connections receive each event. In the replacement
// case the first plugin reconnects one subscriber before its turn.
const measure = (streams: number, mode: "steady" | "replace") => {
  const bus = new InProcessEventBus();
  const active = { orgId: "org", streamId: String(streams - 1) };
  let received = 0;

  const count = () => {
    received += 1;
  };

  bus.subscribe(() => {
    count();

    if (mode === "replace") {
      remove();
      remove = bus.subscribe(count, active);
    }
  });

  for (let i = 0; i < streams; i++) {
    const connections = i === streams - 1 ? 7 : 8;

    for (let j = 0; j < connections; j++) {
      bus.subscribe(count, { orgId: "org", streamId: String(i) });
    }
  }

  let remove = bus.subscribe(count, active);

  bus.subscribe(count, { orgId: "org" });

  const event: DomainEvent = {
    ...active,
    type: "message.appended",
    streamSeq: 1,
    createdAt: new Date().toISOString(),
    payload: { messageId: "one" },
  };

  const times: number[] = [];

  for (let i = 0; i < samples + warmups; i++) {
    const start = performance.now();

    for (let j = 0; j < batch; j++) {
      bus.publish(event);
    }

    if (i >= warmups) {
      times.push(((performance.now() - start) * 1000) / batch);
    }
  }

  assert.equal(received, (samples + warmups) * batch * 10);
  assert.equal(bus.listenerCount(), streams * 8 + 2);
  times.sort((a, b) => a - b);

  return { mode, streams, subscriptions: bus.listenerCount(), p50Us: times[24], p95Us: times[47] };
};

for (const streams of [1, 100, 1_000, 10_000]) {
  console.log(JSON.stringify(measure(streams, "steady")));
  console.log(JSON.stringify(measure(streams, "replace")));
}
