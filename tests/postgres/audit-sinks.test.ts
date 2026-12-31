import { expect, test } from "vitest";
import type { AuditEvent, AuditSink } from "../../src/index.js";
import { createPostgresDatabase } from "../../src/db.js";
import { MessageLayer } from "../../src/service.js";
import { bootstrapOrg } from "../helpers/harness.js";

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
