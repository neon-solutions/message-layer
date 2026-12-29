import { describe, expect, test } from "vitest";
import { InProcessEventBus } from "../../src/event-bus.js";
import type { DomainEvent } from "../../src/types.js";

function makeEvent(overrides: Partial<DomainEvent> = {}): DomainEvent {
  return {
    type: "message.appended",
    orgId: "org-1",
    streamId: "stream-1",
    streamSeq: 1,
    createdAt: new Date().toISOString(),
    payload: { ok: true },
    ...overrides,
  };
}

describe("InProcessEventBus", () => {
  test("delivers events to matching subscribers", () => {
    const bus = new InProcessEventBus();
    const all: string[] = [];
    const filtered: string[] = [];

    bus.subscribe((event) => {
      all.push(event.type);
    });
    bus.subscribe((event) => {
      filtered.push(event.type);
    }, { types: ["cursor.updated"] });

    bus.publish(makeEvent({ type: "message.appended" }));
    bus.publish(makeEvent({ type: "cursor.updated" }));

    expect(all).toStrictEqual(["message.appended", "cursor.updated"]);
    expect(filtered).toStrictEqual(["cursor.updated"]);
  });

  test("orgId and streamId filters are respected", () => {
    const bus = new InProcessEventBus();
    const org1: string[] = [];
    const stream2: (string | null)[] = [];

    bus.subscribe((event) => {
      org1.push(event.orgId);
    }, { orgId: "org-1" });
    bus.subscribe((event) => {
      stream2.push(event.streamId);
    }, { streamId: "stream-2" });
    bus.publish(makeEvent({ orgId: "org-1", streamId: "stream-1" }));
    bus.publish(makeEvent({ orgId: "org-2", streamId: "stream-2" }));

    expect(org1).toStrictEqual(["org-1"]);
    expect(stream2).toStrictEqual(["stream-2"]);
  });

  test("isolates thrown values and promise rejections from other listeners", async () => {
    const logs: string[] = [];
    const heard: string[] = [];
    const bus = new InProcessEventBus((message) => logs.push(message));

    for (const reason of [new Error("oops"), "other"]) {
      bus.subscribe(() => {
        throw reason;
      });
      bus.subscribe(async () => {
        throw reason;
      });
    }

    bus.subscribe((event) => {
      heard.push(event.type);
    });
    bus.publish(makeEvent());

    await Promise.resolve();

    const errors = ["oops", "other"].map((message) => `[event-bus] listener error: ${message}`);

    expect(logs).toStrictEqual([...errors, ...errors]);
    expect(heard).toStrictEqual(["message.appended"]);
  });

  test("continues asynchronous delivery when a listener throws without a logger", async () => {
    const bus = new InProcessEventBus();
    const heard: string[] = [];

    bus.subscribe(() => {
      throw new Error("offline");
    });
    bus.subscribe(async (event) => {
      await Promise.resolve();
      heard.push(event.type);
    }, { orgId: "" });

    bus.publish(makeEvent());
    await Promise.resolve();

    expect(heard).toStrictEqual(["message.appended"]);
  });

  test("unsubscribe stops delivery", () => {
    const bus = new InProcessEventBus();
    const received: string[] = [];

    const unsub = bus.subscribe((event) => {
      received.push(event.type);
    });

    bus.publish(makeEvent());
    unsub();
    bus.publish(makeEvent());

    expect(received).toHaveLength(1);
  });
});

test("merges stream and global subscriptions in order, including changes during delivery", () => {
  const bus = new InProcessEventBus();
  const heard: string[] = [];

  const record = (label: string) => () => {
    heard.push(label);
  };

  for (let i = 0; i < 10; i++) {
    bus.subscribe(record("other"), { streamId: String(i) });
  }

  bus.subscribe(record("first"), { streamId: null });

  const stop = bus.subscribe(() => {
    heard.push("global");
    remove();
    bus.subscribe(record("other"), { streamId: "elsewhere" });
    bus.subscribe(record("late"), { streamId: null });
  });

  const remove = bus.subscribe(record("removed"), { streamId: null });

  bus.subscribe(record("last"));
  bus.publish(makeEvent({ streamId: null }));

  expect(heard).toStrictEqual(["first", "global", "last", "late"]);

  stop();
  remove();
  heard.length = 0;
  bus.publish(makeEvent({ streamId: null }));

  expect(heard).toStrictEqual(["first", "last", "late"]);
  expect(bus.listenerCount()).toBe(14);
});

test("a repeated unsubscribe leaves a replacement bucket intact", () => {
  const bus = new InProcessEventBus();
  const heard: string[] = [];

  const subscribe = (streamId: string) =>
    bus.subscribe((event) => {
      heard.push(event.type);
    }, { streamId });

  // Keep unrelated listeners so lookup has to use the replacement bucket.
  subscribe("other-1");
  subscribe("other-2");

  const stop = subscribe("stream-1");

  stop();

  const replacement = subscribe("stream-1");

  stop();
  bus.publish(makeEvent());
  replacement();
  bus.publish(makeEvent());

  expect(heard).toStrictEqual(["message.appended"]);
  expect(bus.listenerCount()).toBe(2);
});

test("dispatch visits only the event stream and listeners without a stream filter", () => {
  const bus = new InProcessEventBus();
  const heard: string[] = [];

  for (let i = 0; i < 10; i++) {
    bus.subscribe(() => {
      heard.push(String(i));
    }, { streamId: String(i) });
  }

  bus.publish(makeEvent({ streamId: "1" }));
  bus.publish(makeEvent({ streamId: null }));
  bus.subscribe(() => {
    heard.push("all");
  });
  bus.publish(makeEvent({ streamId: "2" }));
  bus.publish(makeEvent({ streamId: "absent" }));

  expect(heard).toStrictEqual(["1", "2", "all", "all"]);
});

test("nested publishes append matching listeners without checking unrelated filters", () => {
  const bus = new InProcessEventBus();
  const heard: string[] = [];
  const unrelatedReads: string[] = [];

  const unrelated = (streamId: string) =>
    bus.subscribe(() => {
      heard.push(streamId);
    }, {
      streamId,
      get orgId() {
        unrelatedReads.push(streamId);

        return "org-1";
      },
    });

  for (let i = 0; i < 8; i++) {
    unrelated(String(i));
  }

  bus.subscribe(() => {
    heard.push("outer");
    bus.publish(makeEvent({ streamId: "inner" }));
  }, { streamId: "outer" });

  bus.subscribe(() => {
    heard.push("inner");
    unrelated("added");
    bus.subscribe((event) => {
      heard.push(`global:${event.streamId}`);
    });
    bus.subscribe(() => {
      heard.push("late outer");
    }, { streamId: "outer" });
  }, { streamId: "inner" });

  bus.publish(makeEvent({ streamId: "outer" }));

  expect(heard).toStrictEqual(["outer", "inner", "global:inner", "global:outer", "late outer"]);
  expect(unrelatedReads).toStrictEqual([]);
});
