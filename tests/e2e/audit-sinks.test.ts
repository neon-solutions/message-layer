import { createHash } from "node:crypto";
import { setTimeout } from "node:timers/promises";
import { Effect } from "effect";
import { TestClock } from "effect/testing";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import type { AuditEvent, AuditSink } from "../../src/index.js";
import {
  defaultServerConfig,
  MessageLayer,
  otlp,
  startServer,
} from "../../src/index.js";
import { AuditDeliveryService, buildMessageLayerLive } from "../../src/service.js";
import { bootstrapOrg, createServiceHarness } from "../helpers/harness.js";
import { attributesOf, startCollector } from "../helpers/otlp-collector.js";
import type { LogRecord } from "../helpers/otlp-collector.js";

let harness: Awaited<ReturnType<typeof createServiceHarness>>;
let opened: { readonly close: () => Promise<void> }[] = [];

beforeEach(async () => {
  harness = await createServiceHarness();
  opened = [];
});

afterEach(async () => {
  for (const { close } of opened.toReversed()) {
    await close();
  }

  await harness.close();
});

const collect = async (...args: Parameters<typeof startCollector>) => {
  const collector = await startCollector(...args);

  opened.push(collector);

  return collector;
};

/** Another server on the database of the harness. */
const serviceWith = (sinks: readonly AuditSink[]) => {
  const service = new MessageLayer(harness.db, { audit: { sinks } });

  opened.push({ close: async () => service.dispose() });

  return service;
};

/** A sink that keeps what it gets, after `before` let it through. */
const memorySink = (
  before: (events: readonly AuditEvent[]) => Promise<void> = async () => undefined,
  name = "memory",
) => {
  const events: AuditEvent[] = [];

  const sink: AuditSink = {
    name,
    write: async (batch) => {
      await before(batch);
      events.push(...batch);
    },
  };

  return { sink, events };
};

/** Ends the server as soon as `count` writes hang, or when it is done. */
const deliverUntilHanging = async (
  name: string,
  count: number,
  before: (events: readonly AuditEvent[]) => boolean,
) => {
  const isStuck = Promise.withResolvers<void>();
  let hanging = 0;

  const { sink, events } = memorySink(async (batch) => {
    if (before(batch)) {
      hanging += 1;

      if (hanging === count) {
        isStuck.resolve();
      }

      await new Promise(() => undefined);
    }
  }, name);

  const service = new MessageLayer(harness.db, { audit: { sinks: [sink] } });
  const stopped = service.deliverAudit().catch(() => undefined);

  await Promise.race([stopped, isStuck.promise]);
  await service.dispose();
  await stopped;

  return events;
};

const event = (seq: number): AuditEvent => ({
  id: `aud_${seq}`,
  orgId: "org_1",
  seq,
  eventType: "message.appended",
  payload: { messageId: "msg_1", actorId: "act_1" },
  prevHash: null,
  eventHash: `hash ${seq}`,
  createdAt: "2026-12-30T12:00:00.123Z",
});

const { signal } = new AbortController();

const verifyChain = (records: readonly LogRecord[]): void => {
  let previous = "";

  for (const record of records) {
    const attributes = attributesOf(record);
    const createdAt = new Date(Number(BigInt(record.timeUnixNano) / 1_000_000n)).toISOString();

    const hash = createHash("sha256")
      .update(`${previous}|${record.eventName}|${attributes["audit.detail"]}|${createdAt}`)
      .digest("hex");

    expect(attributes["audit.previous_hash"]).toBe(previous);
    expect(attributes["audit.hash"]).toBe(hash);
    previous = hash;
  }
};

describe("a server with an OTLP endpoint", () => {
  test("sends each org's log in order, and the endpoint alone can check the hashes", async () => {
    const collector = await collect();

    const server = await startServer({
      port: 0,
      logger: () => undefined,
      config: {
        ...defaultServerConfig({
          ARTIFACTS_STORAGE: "memory",
          AUDIT_OTLP_URL: collector.url,
          AUDIT_OTLP_HEADERS: "authorization=Bearer%20t0ken%2C1, x-tenant=acme",
        }),
        plugins: [],
      },
    });

    opened.push(server);

    const orgs = [await bootstrapOrg(server.service, "A"), await bootstrapOrg(server.service, "B")];

    for (const { admin } of orgs) {
      await server.service.createChannel(admin, "general", "public");
    }

    const logs = await Promise.all(orgs.map(({ orgId }) => server.service.auditRows(orgId)));
    await vi.waitFor(() => expect(collector.taken).toHaveLength(logs.flat().length), 10_000);

    for (const [index, { orgId }] of orgs.entries()) {
      const records = collector.taken.filter(
        (record) => attributesOf(record)["audit.organization.id"] === orgId,
      );

      expect(records.map((record) => attributesOf(record)["audit.id"])).toEqual(
        logs[index]?.map(({ id }) => id),
      );
      verifyChain(records);
    }

    expect(collector.requests[0]?.headers).toMatchObject({
      authorization: "Bearer t0ken,1",
      "x-tenant": "acme",
    });
  });

  test("gets everything later when it was down, and no write waits for it", async () => {
    let isDown = true;
    const collector = await collect(() => (isDown ? { status: 503, body: "Later" } : undefined));
    const service = serviceWith([otlp({ url: collector.url })]);
    const { orgId } = await bootstrapOrg(service);

    await vi.waitFor(() => expect(collector.requests.length).toBeGreaterThan(1), 10_000);
    expect(collector.taken).toEqual([]);
    isDown = false;

    const rows = await service.auditRows(orgId);
    await vi.waitFor(() => expect(collector.taken).toHaveLength(rows.length), 10_000);
  });
});

describe("delivery", () => {
  test("a new sink gets the whole log in batches, and each entry once", async () => {
    const { orgId, admin } = await bootstrapOrg(harness.service);

    for (let index = 0; index < 205; index += 1) {
      await harness.service.updateCursor(admin, await channelOf(admin), index, index);
    }

    const sizes: number[] = [];
    const { sink, events } = memorySink(async (batch) => void sizes.push(batch.length));
    const service = serviceWith([sink]);

    await service.deliverAudit();
    await service.deliverAudit();

    const rows = await service.auditRows(orgId);
    expect(events).toEqual(
      rows.map((row, index) => ({ ...row, orgId, seq: events[index]?.seq })),
    );
    expect(events.map(({ seq }) => seq)).toEqual(
      events.map(({ seq }) => seq).toSorted((a, b) => a - b),
    );
    expect(sizes).toEqual([100, 100, rows.length - 200]);
  });

  test("a sink that fails gets the same entries again, and does not stop another one", async () => {
    let failures = 2;

    const broken = memorySink(async () => {
      failures -= 1;

      if (failures >= 0) {
        throw new Error("It is down");
      }
    });

    const healthy = memorySink(undefined, "healthy");
    const { orgId } = await bootstrapOrg(harness.service);
    const service = serviceWith([broken.sink, healthy.sink]);

    await service.deliverAudit();
    expect(broken.events).toEqual([]);
    expect(healthy.events).toHaveLength((await service.auditRows(orgId)).length);
    await service.deliverAudit();
    expect(broken.events).toEqual([]);
    await service.deliverAudit();
    expect(broken.events).toEqual(healthy.events);
  });

  test("goes on after entries that a sink refuses", async () => {
    const events: AuditEvent[] = [];

    const sink: AuditSink = {
      name: "strict",
      write: async (batch) => {
        events.push(...batch);

        return { rejected: 1, reason: "It is too old" };
      },
    };

    await bootstrapOrg(harness.service);
    const service = serviceWith([sink]);

    await service.deliverAudit();
    const { length } = events;
    expect(length).toBeGreaterThan(0);
    await service.deliverAudit();
    expect(events).toHaveLength(length);
  });

  test("goes on after an answer that is broken, and after one that is null", async () => {
    const { orgId } = await bootstrapOrg(harness.service);
    const batches: (readonly AuditEvent[])[] = [];

    const sink: AuditSink = {
      name: "broken",
      write: async (events) => {
        batches.push(events);

        if (batches.length > 1) {
          return JSON.parse("null");
        }

        return {
          rejected: 1,
          get reason(): string {
            throw new Error("It has no reason");
          },
        };
      },
    };

    const service = serviceWith([sink]);
    // The first call starts the server.
    const rows = await service.auditRows(orgId);
    await vi.waitFor(() => expect(batches).toHaveLength(2), 10_000);
    expect(batches[1]).toEqual(batches[0]);
    expect(batches[1]).toHaveLength(rows.length);
    await service.deliverAudit();
    expect(batches).toHaveLength(2);
  });

  test("leaves an org to another server until its lease ends", async () => {
    const { orgId } = await bootstrapOrg(harness.service);
    const { sink, events } = memorySink();
    const service = serviceWith([sink]);

    const lease = async (until: number) =>
      harness.db.query(
        `INSERT INTO audit_sink_positions(sink,org_id,audit_seq,lease,leased_until)
         VALUES ('memory',?,0,'other',?)
         ON CONFLICT (sink,org_id) DO UPDATE SET leased_until=excluded.leased_until`,
        [orgId, new Date(Date.now() + until).toISOString()],
      );

    await lease(60_000);
    await service.deliverAudit();
    expect(events).toEqual([]);
    await lease(-1);
    await service.deliverAudit();
    expect(events).toHaveLength((await service.auditRows(orgId)).length);
  });

  test("stops when another server took over during a write", async () => {
    const { orgId, admin } = await bootstrapOrg(harness.service);

    for (let index = 0; index < 101; index += 1) {
      await harness.service.updateCursor(admin, await channelOf(admin), index, index);
    }

    let writes = 0;

    const { sink } = memorySink(async () => {
      writes += 1;
      await harness.db.query("UPDATE audit_sink_positions SET lease='other' WHERE org_id=?", [
        orgId,
      ]);
    });

    await serviceWith([sink]).deliverAudit();
    expect(writes).toBe(1);

    const { rows } = await harness.db.query("SELECT lease FROM audit_sink_positions");
    expect(rows).toEqual([{ lease: "other" }]);
  });

  test("tries again when it cannot read the log", async () => {
    const { sink, events } = memorySink();

    await bootstrapOrg(harness.service);
    await harness.db.query("ALTER TABLE audit_sink_positions RENAME TO hidden");
    const service = serviceWith([sink]);

    await service.deliverAudit();
    expect(events).toEqual([]);
    await harness.db.query("ALTER TABLE hidden RENAME TO audit_sink_positions");
    await vi.waitFor(() => expect(events.length).toBeGreaterThan(0), 10_000);
  });

  test("forgets the position of a deleted org", async () => {
    const { orgId, admin } = await bootstrapOrg(harness.service);
    const { sink } = memorySink();
    const service = serviceWith([sink]);

    await service.deliverAudit();
    await service.deleteOrg({ ...admin, scopes: ["org:admin"] }, orgId);
    const { rows } = await harness.db.query("SELECT 1 FROM audit_sink_positions");
    expect(rows).toEqual([]);
  });

  test("a slow sink gets fewer entries at once until it has all", async () => {
    const { orgId, admin } = await bootstrapOrg(harness.service);

    for (let index = 0; index < 205; index += 1) {
      await harness.service.updateCursor(admin, await channelOf(admin), index, index);
    }

    const events: AuditEvent[] = [];
    const sizes: number[] = [];
    let capacity = 1;

    const sink: AuditSink = {
      name: "slow",
      write: async (batch) => {
        sizes.push(batch.length);

        if (batch.length > capacity) {
          // It has a shorter limit of its own, which it does not always keep.
          if (batch.length < 100) {
            throw new DOMException("Too slow", "TimeoutError");
          }

          await new Promise(() => undefined);
        }

        events.push(...batch);
      },
    };

    await Effect.gen(function* () {
      const delivery = yield* AuditDeliveryService;
      const rows = yield* Effect.promise(async () => harness.service.auditRows(orgId));

      while (events.length < rows.length) {
        yield* TestClock.adjust("2 minutes");
        // The database answers in real time.
        yield* Effect.promise(async () => setTimeout(20));
      }

      expect(events.map(({ id }) => id)).toEqual(rows.map(({ id }) => id));
      expect(sizes.slice(0, 10)).toEqual([100, 50, 25, 13, 7, 4, 2, 1, 1, 1]);

      capacity = 100;

      for (let index = 205; index < 305; index += 1) {
        yield* Effect.promise(async () =>
          harness.service.updateCursor(admin, await channelOf(admin), index, index),
        );
      }

      yield* delivery.deliver;
      expect(sizes.at(-1)).toBe(100);
    }).pipe(
      Effect.provide(buildMessageLayerLive(harness.db, { audit: { sinks: [sink] } })),
      Effect.provide(TestClock.layer()),
      Effect.runPromise,
    );
  });

  test("orgs that hang do not keep the others from a host that stops after each attempt", async () => {
    const orgs = [];

    for (const name of ["A", "B", "C", "D", "E"]) {
      orgs.push((await bootstrapOrg(harness.service, name)).orgId);
    }

    // The database decides about the order, so each one is the only one that does not hang.
    await Promise.all(
      orgs.map(async (healthy) => {
        const events: AuditEvent[] = [];

        for (let attempts = 0; attempts < 2; attempts += 1) {
          // It sends for four orgs at once.
          events.push(
            ...(await deliverUntilHanging(healthy, 4, ([first]) => first?.orgId !== healthy)),
          );
        }

        expect(new Set(events.map(({ orgId }) => orgId))).toEqual(new Set([healthy]));
      }),
    );
  });

  test("an org that waits gets its turn, however many others come", async () => {
    const { orgId } = await bootstrapOrg(harness.service, "Waits");
    const known = new Set<string>();

    const events: AuditEvent[] = [];

    for (let attempts = 0; attempts < 4; attempts += 1) {
      for (const name of ["A", "B", "C", "D"]) {
        await bootstrapOrg(harness.service, name);
      }

      events.push(
        ...(await deliverUntilHanging("memory", 4, ([first]) => {
          const isNew = first !== undefined && !known.has(first.orgId);

          known.add(first?.orgId ?? "");

          return isNew;
        })),
      );
    }

    expect(events.map((entry) => entry.orgId)).toContain(orgId);
  });

  test("goes on after any number of timeouts", async () => {
    const { orgId } = await bootstrapOrg(harness.service);
    const { sink, events } = memorySink();

    await harness.db.query(
      "INSERT INTO audit_sink_positions(sink,org_id,audit_seq,timeouts) VALUES ('memory',?,0,2000)",
      [orgId],
    );
    await serviceWith([sink]).deliverAudit();
    expect(events).toHaveLength((await harness.service.auditRows(orgId)).length);
  });

  test("a sink that was down gets more entries at once again", async () => {
    const { orgId, admin } = await bootstrapOrg(harness.service);
    const channelId = await channelOf(admin);

    for (let index = 0; index < 300; index += 1) {
      await harness.service.updateCursor(admin, channelId, index, index);
    }

    const sizes: number[] = [];
    let isDown = true;

    const { sink, events } = memorySink(async (batch) => {
      if (isDown) {
        throw new DOMException("No answer", "TimeoutError");
      }

      sizes.push(batch.length);
    });

    const service = serviceWith([sink]);

    for (let attempts = 0; attempts < 9; attempts += 1) {
      await service.deliverAudit();
    }

    isDown = false;
    await service.deliverAudit();
    expect(sizes.slice(0, 51)).toEqual([
      ...[1, 2, 4, 7, 13].flatMap((size) => Array.from({ length: 10 }, () => size)),
      25,
    ]);
    expect(events).toHaveLength((await harness.service.auditRows(orgId)).length);
  });

  test("a slow sink gets fewer entries at once from a host that stops after each attempt", async () => {
    const { orgId, admin } = await bootstrapOrg(harness.service);

    for (let index = 0; index < 20; index += 1) {
      await harness.service.updateCursor(admin, await channelOf(admin), index, index);
    }

    const events: AuditEvent[] = [];

    for (let attempts = 0; attempts < 5; attempts += 1) {
      events.push(...(await deliverUntilHanging("memory", 1, (batch) => batch.length > 9)));
    }

    const rows = await harness.service.auditRows(orgId);
    expect(events.map(({ id }) => id)).toEqual(rows.map(({ id }) => id));
  });

  test("an org that never stops writing does not keep the others waiting", async () => {
    const busy = await bootstrapOrg(harness.service, "Busy");
    const channelId = await channelOf(busy.admin);
    let writes = 0;

    const { sink, events } = memorySink(async ([first]) => {
      if (first?.orgId === busy.orgId && writes < 20) {
        writes += 1;
        await harness.service.updateCursor(busy.admin, channelId, writes, writes);
      }
    });

    const { orgId } = await bootstrapOrg(harness.service, "Quiet");
    await serviceWith([sink]).deliverAudit();
    expect(events.filter((entry) => entry.orgId === orgId)).toHaveLength(
      (await harness.service.auditRows(orgId)).length,
    );
    expect(writes).toBe(1);
  });

  test("needs a name for each sink", () => {
    const url = "https://example.com/v1/logs";

    const { name: _, ...nameless } = otlp({ url });

    for (const sinks of [
      [otlp({ url }), otlp({ url })],
      [otlp({ url, name: "" })],
      // As JavaScript allows it.
      [JSON.parse(JSON.stringify(nameless))],
      [otlp({ url, name: "1" }), JSON.parse('{ "name": 1 }')],
      // Postgres stores both as the same text.
      [otlp({ url, name: "a\uD800" }), otlp({ url, name: "a\uFFFD" })],
    ]) {
      expect(() => new MessageLayer(harness.db, { audit: { sinks } })).toThrow("name of its own");
      expect(() => buildMessageLayerLive(harness.db, { audit: { sinks } })).toThrow(
        "name of its own",
      );
    }
  });
});

describe("otlp()", () => {
  test("sends an entry as a log record", async () => {
    const collector = await collect();

    expect(await otlp({ url: collector.url }).write([event(7)], { signal })).toBeUndefined();
    expect(collector.taken).toEqual([
      {
        timeUnixNano: "1798632000123000000",
        observedTimeUnixNano: "1798632000123000000",
        severityNumber: 9,
        severityText: "INFO",
        eventName: "message.appended",
        body: { stringValue: "message.appended" },
        attributes: [
          { key: "audit.organization.id", value: { stringValue: "org_1" } },
          { key: "audit.seq", value: { intValue: "7" } },
          { key: "audit.id", value: { stringValue: "aud_7" } },
          { key: "audit.action", value: { stringValue: "message.appended" } },
          { key: "audit.detail", value: { stringValue: '{"actorId":"act_1","messageId":"msg_1"}' } },
          { key: "audit.hash", value: { stringValue: "hash 7" } },
          { key: "audit.previous_hash", value: { stringValue: "" } },
        ],
      },
    ]);
  });

  test("sends the others when the endpoint refuses some entries", async () => {
    const refused = [12, 13];

    for (const status of [400, 413]) {
      const collector = await collect((records) =>
        records.some((record) => refused.includes(Number(attributesOf(record)["audit.seq"])))
          ? { status, body: "It is too old" }
          : undefined,
      );

      const events = Array.from({ length: 25 }, (_, index) => event(index + 1));

      expect(await otlp({ url: collector.url }).write(events, { signal })).toEqual({
        rejected: 2,
        reason: `The OTLP endpoint answered ${status}: It is too old`,
      });

      const numbers = collector.taken.map((record) => Number(attributesOf(record)["audit.seq"]));
      expect(numbers).toEqual(
        events.map(({ seq }) => seq).filter((seq) => !refused.includes(seq)),
      );
    }

    // Together they were too large, and each one alone is not.
    const small = await collect(async (records) => {
      if (records.length > 1) {
        // As nginx answers.
        return { status: 413, headers: { "content-type": "text/html" } };
      }

      // The first entries take the longest.
      await setTimeout(20 / Number(attributesOf(records[0]!)["audit.seq"]));

      return undefined;
    });

    const events = [1, 2, 3, 4, 5].map((seq) => event(seq));
    expect(await otlp({ url: small.url }).write(events, { signal })).toBeUndefined();
    expect(small.taken.map((record) => attributesOf(record)["audit.seq"])).toEqual([
      "1",
      "2",
      "3",
      "4",
      "5",
    ]);
  });

  test("asks for fewer entries when a rate limit refuses several of them", async () => {
    const { url } = await collect(() => ({ status: 429, body: "Slow down" }));
    const sink = otlp({ url });
    const message = "The OTLP endpoint answered 429: Slow down";

    await expect(sink.write([event(1), event(2)], { signal })).rejects.toMatchObject({
      name: "TimeoutError",
      message,
    });
    await expect(sink.write([event(1)], { signal })).rejects.toMatchObject({
      name: "Error",
      message,
    });
  });

  test("asks for fewer entries when the endpoint took only the first of them", async () => {
    let taken = 0;

    const { url } = await collect((records) => {
      if (records.length > 1) {
        return { status: 413 };
      }

      taken += 1;

      return taken > 1 ? { status: 429, body: "Slow down" } : undefined;
    });

    await expect(otlp({ url }).write([event(1), event(2)], { signal })).rejects.toMatchObject({
      name: "TimeoutError",
      message: expect.stringContaining("The OTLP endpoint answered 429: Slow down"),
    });
  });

  test("reports the entries that the endpoint took and dropped", async () => {
    for (const [partialSuccess, rejection] of [
      [
        { rejectedLogRecords: "2", errorMessage: "too old" },
        { rejected: 2, reason: "too old" },
      ],
      [{ rejectedLogRecords: 1 }, { rejected: 1, reason: "The endpoint gave no reason" }],
      [{ rejectedLogRecords: "0" }, undefined],
      [{}, undefined],
    ] as const) {
      const { url } = await collect(() => ({ body: JSON.stringify({ partialSuccess }) }));

      expect(await otlp({ url }).write([event(1), event(2)], { signal })).toEqual(rejection);
    }

    // Loki answers without a body.
    const { url } = await collect(() => ({ status: 204 }));
    expect(await otlp({ url }).write([event(1)], { signal })).toBeUndefined();
  });

  test("fails when the endpoint does not take the entries, so that they come again", async () => {
    const elsewhere = await collect();

    for (const [answer, message] of [
      [{ status: 401, body: "Who are you?" }, "answered 401: Who are you?"],
      [{ status: 429, body: "Slow down" }, "answered 429"],
      [{ headers: { "content-type": "Text/HTML" }, body: "<h1>Sign in" }, "answered 200: <h1>"],
      [
        { status: 400, headers: { "content-type": "text/html" }, body: "<h1>Wrong" },
        "answered 400: <h1>",
      ],
      [{ status: 260, body: "Ingestion blocked" }, "answered 260: Ingestion blocked"],
      [{ status: 307, headers: { location: elsewhere.url } }, "fetch failed"],
    ] as const) {
      const { url } = await collect(() => answer);

      await expect(otlp({ url }).write([event(1)], { signal })).rejects.toThrow(message);
    }

    // A redirect would take the credentials along.
    expect(elsewhere.requests).toEqual([]);
  });

  test("removes its credentials from an answer that repeats them", async () => {
    const { url } = await collect((_records, { authorization }) => ({
      status: 401,
      body: `Invalid: ${authorization}, ${authorization?.split(" ").at(-1)}`,
    }));

    for (const token of ["s3cret-token", "k3y"]) {
      const headers = { "x-part": token.slice(0, 2), authorization: `Bearer ${token}` };
      const sink = otlp({ url, headers });

      headers.authorization = "Bearer changed";
      const failure = await sink.write([event(1)], { signal }).then(String, String);

      expect(failure).toContain("Invalid: *** ***, ***");
      expect(failure).not.toContain(token);
    }
  });

  test("removes its credentials from an answer that escapes them as JSON", async () => {
    const { url } = await collect((_records, { authorization }) => {
      const message = `Invalid: token=${authorization?.split(" ").at(-1)}`;
      const json = JSON.stringify({ message }).replaceAll("/", "\\/").replaceAll("+", "\\u002B");

      return { status: 401, body: `${message} ${json}` };
    });

    for (const token of [String.raw`a/b+c"d\e\\f==`, "\\".repeat(200), "ab12".repeat(2000)]) {
      // Without care, `2` breaks up the escape `\u002B`, and `=a` takes the start of the token.
      const headers = { "x-tenant": "2", "x-part": "=a", authorization: `Basic ${token}` };

      const failure = await otlp({ url, headers })
        .write([event(1)], { signal })
        .then(String, String);

      expect(failure).toBe(
        'Error: The OTLP endpoint answered 401: Invalid: token=*** {"message":"Invalid: token=***"}',
      );
    }
  });

  test("removes its credentials from JSON inside of JSON", async () => {
    const { url } = await collect((_records, { authorization }) => {
      const message = `Invalid: ${authorization}`;
      const json = JSON.stringify({ message }).replaceAll("/", "\\/").replaceAll("+", "\\u002B");

      return { status: 502, body: JSON.stringify({ upstream: json }) };
    });

    const headers = { authorization: String.raw`Basic a/b+c"d\e==` };

    await expect(otlp({ url, headers }).write([event(1)], { signal })).rejects.toThrow(
      'answered 502: {"upstream":"{"message":"Invalid: *** ***"}"}',
    );
  });

  test("refuses options that cannot work, without repeating a credential", () => {
    const url = "https://example.com/v1/logs";

    expect(() => otlp({ url: "collector" })).toThrow("http(s) address");
    expect(() => otlp({ url: "collector:4318" })).toThrow("http(s) address");

    for (const user of ["me", ":s3cret"]) {
      expect(() => otlp({ url: `https://${user}@example.com/v1/logs` })).toThrow(
        /^The url of otlp\(\) must not have a password. Use headers.$/u,
      );
    }

    expect(() => otlp({ url, headers: { authorization: "s3cret\nvalue" } })).toThrow(
      /^otlp\(\) cannot send the header "authorization"$/u,
    );
  });
});

const channels = new Map<string, string>();

/** One channel for each org, for tests that only need many entries. */
const channelOf = async (admin: Awaited<ReturnType<typeof bootstrapOrg>>["admin"]) => {
  const channel =
    channels.get(admin.orgId) ?? (await harness.service.createChannel(admin, "general", "public"));

  channels.set(admin.orgId, channel);

  return channel;
};
