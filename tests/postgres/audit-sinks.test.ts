import { Effect } from "effect";
import { expect, test, vi } from "vitest";
import type { AuditEvent, AuditSink } from "../../src/index.js";
import { createPostgresDatabase } from "../../src/db.js";
import { ChannelService, MessageLayer } from "../../src/service.js";
import { bootstrapOrg } from "../helpers/harness.js";
import { lockWaiters } from "../helpers/lock-waiters.js";

test("servers that send at the same time deliver each entry once and in order", async () => {
  const url = process.env.POSTGRES_TEST_URL ?? "";
  const received = new Map<string, AuditEvent[]>();
  const senders = new Set<number>();

  const sinkOf = (server: number): AuditSink => ({
    // The database can have the orgs of other tests, and their positions are not for this sink.
    name: "two-servers",
    write: async (events) => {
      senders.add(server);

      for (const event of events) {
        received.set(event.orgId, [...(received.get(event.orgId) ?? []), event]);
      }
    },
  });

  // Only one of them can create the tables of an empty database.
  await (await createPostgresDatabase(url)).close?.();

  const servers = await Promise.all(
    [0, 1, 2].map(async (server) => {
      const db = await createPostgresDatabase(url);

      return { db, service: new MessageLayer(db, { audit: { sinks: [sinkOf(server)] } }) };
    }),
  );

  const orgIds = await Promise.all(
    Array.from({ length: 12 }, async (_, index) => {
      const { service } = servers[index % servers.length]!;
      const { orgId, admin } = await bootstrapOrg(service, `Org ${index}`);

      await Promise.all(
        ["a", "b", "c", "d"].map(async (name) => service.createChannel(admin, name, "public")),
      );
      await Promise.all(servers.map(async (server) => server.service.deliverAudit()));

      return orgId;
    }),
  );

  // An org that another server had in the last round waits for the next one.
  await Promise.all(servers.map(async ({ service }) => service.deliverAudit()));
  await servers[0]!.service.deliverAudit();

  for (const orgId of orgIds) {
    const rows = await servers[0]!.service.auditRows(orgId);

    expect(received.get(orgId)?.map(({ id }) => id)).toEqual(rows.map(({ id }) => id));
  }

  expect(senders.size).toBeGreaterThan(1);

  for (const { db, service } of servers) {
    await service.dispose();
    await db.close?.();
  }
});

test("sends an entry whose caller went away while Postgres saved it", async () => {
  const db = await createPostgresDatabase(process.env.POSTGRES_TEST_URL ?? "");
  const holder = await db.acquireTxClient();
  const received: AuditEvent[] = [];

  const sink: AuditSink = {
    name: "went-away",
    write: async (events) => void received.push(...events),
  };

  const service = new MessageLayer(db, { audit: { sinks: [sink] } });
  const { orgId, admin } = await bootstrapOrg(service);
  const own = () => received.filter((entry) => entry.orgId === orgId).map(({ id }) => id);

  try {
    // The first delivery of a new service comes without a write, and would hide a missed one.
    const before = await service.auditRows(orgId);
    await vi.waitFor(() => expect(own()).toHaveLength(before.length), 10_000);
    await db.query(
      "CREATE FUNCTION wait_at_commit() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_advisory_xact_lock(54); RETURN NULL; END'",
    );
    await db.query(
      `CREATE CONSTRAINT TRIGGER wait_at_commit AFTER INSERT ON audit_events
       DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.org_id = '${orgId}')
       EXECUTE FUNCTION wait_at_commit()`,
    );
    await holder.client.query("SELECT pg_advisory_lock(54)");

    const caller = new AbortController();

    const write = expect(
      service.runtime.runPromise(
        Effect.flatMap(ChannelService, (channels) =>
          channels.createChannel(admin, "general", "public"),
        ),
        { signal: caller.signal },
      ),
    ).rejects.toThrow();

    await expect.poll(async () => lockWaiters(db)).toBe(1);
    caller.abort();
    await holder.client.query("SELECT pg_advisory_unlock(54)");
    await write;

    const rows = await service.auditRows(orgId);
    expect(rows.map(({ eventType }) => eventType)).toContain("channel.created");
    await vi.waitFor(() => expect(own()).toEqual(rows.map(({ id }) => id)), 10_000);
  } finally {
    await db.query("DROP TRIGGER IF EXISTS wait_at_commit ON audit_events");
    await db.query("DROP FUNCTION IF EXISTS wait_at_commit()");
    await holder.release(true);
    await service.dispose();
    await db.close?.();
  }
});
