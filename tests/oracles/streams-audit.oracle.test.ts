import { boolean, constantFrom, integer, option, record } from "fast-check";
import type { Arbitrary } from "fast-check";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Predicate, Result, Schema } from "effect";
import { createServiceHarness } from "../helpers/harness.js";
import {
  applyPluginSchemas,
  applyPluginsToApp,
  createApp,
  defaultServerConfig,
} from "../../src/index.js";
import type { JsonObject } from "../../src/core/schemas.js";
import type { MessageLayer, Principal } from "../../src/index.js";
import { webhookPlugin } from "../../src/plugins/webhooks.js";
import { durableStreamsPlugin } from "../../src/plugins/durable-streams.js";
import { durableStreamsStoragePlugin } from "../../src/plugins/durable-streams-storage.js";

type IntegrityScenario = {
  messageCount: number;
  redactIndex: number | null;
  editLast: boolean;
  tamper: "link" | "payload" | "none";
  reRegisterDisabledCommand: boolean;
  deleteChannelCleanup: boolean;
  deleteOrgWithPluginRows: boolean;
};

const scenarioArb: Arbitrary<IntegrityScenario> = record({
  messageCount: integer({ min: 1, max: 5 }),
  redactIndex: option(integer({ min: 0, max: 4 }), { nil: null }),
  editLast: boolean(),
  tamper: constantFrom("link" as const, "payload" as const, "none" as const),
  reRegisterDisabledCommand: boolean(),
  deleteChannelCleanup: boolean(),
  deleteOrgWithPluginRows: boolean(),
});

const IntegrityObservationSchema = Schema.Struct({
  streamSeqs: Schema.Array(Schema.Finite),
  redactedSlotPreserved: Schema.Boolean,
  auditValidBeforeTamper: Schema.Boolean,
  firstBadIndex: Schema.NullOr(Schema.Finite),
  auditEvents: Schema.Array(Schema.String),
  replay: Schema.Array(Schema.String),
  actorTail: Schema.Array(Schema.String),
  unfilteredTail: Schema.Array(Schema.String),
  retryMatched: Schema.Boolean,
  reRegisterCommandSucceeded: Schema.Boolean,
  orphanedChannelRows: Schema.Finite,
  deleteOrgSucceeded: Schema.Boolean,
});

type IntegrityObservation = typeof IntegrityObservationSchema.Type;

const expectedEvents = (plan: IntegrityScenario): string[] => {
  const events = Array.from({ length: plan.messageCount }, (_, index) => `message.appended ${index}`);

  if (plan.editLast) {
    events.push(`message.edited ${plan.messageCount - 1}`);
  }

  if (plan.redactIndex !== null && plan.redactIndex < plan.messageCount) {
    events.push(`message.redacted ${plan.redactIndex}`);
  }

  return events;
};

type IntegrityContext = {
  service: MessageLayer;
  admin: Principal;
  orgId: string;
  actorId: string;
  channelId: string;
  appFetch: (request: Request) => Promise<Response>;
  markReach: (state: string) => void;
  recordFailure: (checkpoint: string, message: string) => void;
};

const noopLogger = (): void => undefined;

const verifyRedaction = async (
  ctx: IntegrityContext,
  messageIds: readonly string[],
  redactIndex: number | null,
): Promise<boolean> => {
  if (redactIndex === null || redactIndex >= messageIds.length) {
    return true;
  }

  const targetId = messageIds.at(redactIndex);

  if (targetId === undefined) {
    return false;
  }

  await ctx.service.redactMessage(ctx.admin, targetId, "oracle redact");
  const listed = await ctx.service.listMessages(ctx.admin, ctx.channelId, { streamType: "channel" });
  const row = listed.find((m) => m.id === targetId);

  return Boolean(row && row.redacted && row.parts.length === 0 && row.streamSeq === redactIndex + 1);
};

const verifyReRegisterCommand = async (ctx: IntegrityContext): Promise<boolean> => {
  ctx.markReach("reregister-disabled-command");

  const firstReg = await ctx.service.registerCommand(ctx.admin, {
    name: "ship",
    description: "ship v1",
    channelId: ctx.channelId,
  });

  await ctx.service.resolvePermissionRequest(ctx.admin, firstReg.requestId, true);
  await ctx.service.deleteCommand(ctx.admin, firstReg.commandId);

  try {
    await ctx.service.registerCommand(ctx.admin, {
      name: "ship",
      description: "ship v2",
      channelId: ctx.channelId,
    });

    return true;
  } catch (error) {
    ctx.recordFailure("reRegisterError", error instanceof Error ? error.message : String(error));

    return false;
  }
};

const verifyDeleteChannelCleanup = async (ctx: IntegrityContext): Promise<number> => {
  ctx.markReach("delete-channel-cleanup");
  const tempCh = await ctx.service.createChannel(ctx.admin, "ephemeral", "public");
  await ctx.service.updateCursor(ctx.admin, tempCh, 1, 1);
  await ctx.service.createGrant(ctx.admin, ctx.actorId, "channel", tempCh, "message:append");
  await ctx.service.createPermissionRequest(ctx.admin, "message:append", "channel", tempCh);
  await ctx.service.registerArtifact(ctx.admin, {
    streamId: tempCh,
    streamType: "channel",
    filename: "note.txt",
    contentType: "text/plain",
    content: Buffer.from("hello"),
  });
  await ctx.service.deleteChannel(ctx.admin, tempCh);

  const cur = await ctx.service.db.query(
    "SELECT COUNT(*)::text AS cnt FROM cursors WHERE stream_id=?",
    [tempCh],
  );

  const grants = await ctx.service.db.query(
    "SELECT COUNT(*)::text AS cnt FROM grants WHERE resource_type='channel' AND resource_id=?",
    [tempCh],
  );

  const reqs = await ctx.service.db.query(
    "SELECT COUNT(*)::text AS cnt FROM permission_requests WHERE resource_type='channel' AND resource_id=?",
    [tempCh],
  );

  const arts = await ctx.service.db.query(
    "SELECT COUNT(*)::text AS cnt FROM artifacts WHERE stream_id=?",
    [tempCh],
  );

  return (
    Number(cur.rows.at(0)?.cnt ?? 0) +
    Number(grants.rows.at(0)?.cnt ?? 0) +
    Number(reqs.rows.at(0)?.cnt ?? 0) +
    Number(arts.rows.at(0)?.cnt ?? 0)
  );
};

const verifyTamper = async (ctx: IntegrityContext, tamper: IntegrityScenario["tamper"]) => {
  if (tamper === "link") {
    ctx.markReach("tampered-prev-hash");
    await ctx.service.db.query("UPDATE audit_events SET prev_hash='tampered-link' WHERE org_id=? AND audit_seq=2", [ctx.orgId]);
  } else if (tamper === "payload") {
    ctx.markReach("tampered-payload");
    await ctx.service.db.query("UPDATE audit_events SET payload_json='{}' WHERE org_id=? AND audit_seq=1", [ctx.orgId]);
  }

  const result = await ctx.service.verifyAuditChain(ctx.orgId);

  return result.valid ? null : result.firstBadIndex ?? -1;
};

const seedPluginRow = async (
  ctx: IntegrityContext,
  path: string,
  bodyJson: string,
): Promise<void> => {
  const res = await ctx.appFetch(
    new Request(`http://localhost${path}`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-principal": JSON.stringify(ctx.admin),
      },
      body: bodyJson,
    }),
  );

  if (!res.ok) {
    throw new Error(`seed ${path} failed with ${res.status}: ${await res.text()}`);
  }
};

const verifyDeleteOrgWithPlugins = async (ctx: IntegrityContext): Promise<boolean> => {
  ctx.markReach("delete-org-with-plugins");

  await seedPluginRow(
    ctx,
    "/v1/webhooks/subscriptions",
    JSON.stringify({ endpoint: "http://127.0.0.1:9/hook", eventTypes: ["message.appended"] }),
  );

  await seedPluginRow(
    ctx,
    "/v1/durable-streams",
    JSON.stringify({ targetStreamId: ctx.channelId, targetStreamType: "channel" }),
  );

  await seedPluginRow(
    ctx,
    "/v1/durable-streams-storage",
    JSON.stringify({ targetStreamId: ctx.channelId, targetStreamType: "channel" }),
  );

  try {
    await ctx.service.deleteOrg(ctx.admin, ctx.orgId);

    return true;
  } catch (error) {
    ctx.recordFailure("deleteOrgError", error instanceof Error ? error.message : String(error));

    return false;
  }
};

const corruptIntegrityTrace = (trace: readonly Observation[]): Observation[] =>
  trace.map((obs) => {
    if (obs.checkpoint !== "integrity") {
      return obs;
    }

    const parsed = Schema.decodeUnknownResult(IntegrityObservationSchema)(obs.value);

    if (Result.isFailure(parsed)) {
      return obs;
    }

    return {
      ...obs,
      value: { ...parsed.success, firstBadIndex: null },
    };
  });

oracleProperty({
  id: "ml-streams-audit-integrity",
  law: {
    statement:
      "Appends take the positions from 1 without gaps; a redacted message keeps its position and loses its parts; the audit trail and replay agree on every append, edit and redaction after retries; actor filtering precedes the limit; verification identifies the first corrupted link or payload; disabled channel-scoped commands can be re-registered; deleteChannel removes cursors/grants/permission_requests/artifacts; and deleteOrg succeeds cleanly even when plugin tables reference the org.",
    authority: "docs/spec/events.md, docs/spec/concepts.md",
    limits: "In-process PGlite driver with webhooks and durable-streams plugins registered.",
  },
  owns: ["src/core/audit.ts", "src/core/messages-read.ts", "src/core/messages-write.ts"],
  histories: {
    arbitrary: scenarioArb,
    runs: 10,
    fixedSeeds: [7, 2026],
    states: [
      "tampered-payload",
      "edit-before-retry",
      "tampered-prev-hash",
      "reregister-disabled-command",
      "delete-channel-cleanup",
      "delete-org-with-plugins",
    ],
    constructed: [
      ...[0, 4].map((redactIndex) => ({
        name: `redaction keeps slot ${redactIndex + 1} of five through cleanup`,
        enters: ["delete-channel-cleanup", "delete-org-with-plugins"],
        build: (): IntegrityScenario => ({
          messageCount: 5,
          redactIndex,
          tamper: "none",
          editLast: true,
          reRegisterDisabledCommand: true,
          deleteChannelCleanup: true,
          deleteOrgWithPluginRows: true,
        }),
      })),
      {
        name: "edit and redact the same message before retry and payload tampering",
        enters: ["tampered-payload", "edit-before-retry"],
        build: (): IntegrityScenario => ({
          messageCount: 2,
          redactIndex: 1,
          tamper: "payload",
          editLast: true,
          reRegisterDisabledCommand: false,
          deleteChannelCleanup: false,
          deleteOrgWithPluginRows: false,
        }),
      },
      {
        name: "all integrity invariants exercised together",
        enters: [
          "tampered-prev-hash",
          "reregister-disabled-command",
          "delete-channel-cleanup",
          "delete-org-with-plugins",
        ],
        build: () => ({
          messageCount: 3,
          redactIndex: 1,
          tamper: "link" as const,
          editLast: false,
          reRegisterDisabledCommand: true,
          deleteChannelCleanup: true,
          deleteOrgWithPluginRows: true,
        }),
      },
    ],
    bases: 1,
  },
  model: (plan): IntegrityObservation => ({
    streamSeqs: Array.from({ length: plan.messageCount }, (_, idx) => idx + 1),
    redactedSlotPreserved: true,
    auditValidBeforeTamper: true,
    firstBadIndex: { link: 1, payload: 0, none: null }[plan.tamper],
    auditEvents: expectedEvents(plan),
    replay: expectedEvents(plan).map((event, index) => `${index + 1} ${event}`),
    actorTail: expectedEvents(plan).slice(-2),
    unfilteredTail: [...expectedEvents(plan).slice(-1), "membership.updated -1"],
    retryMatched: true,
    reRegisterCommandSucceeded: true,
    orphanedChannelRows: 0,
    deleteOrgSucceeded: true,
  }),
  driver: async (plan, observe) => {
    const { db, bus, service, close } = await createServiceHarness();

    const plugins = [
      webhookPlugin({ allowPrivateNetworks: true }),
      durableStreamsPlugin(),
      durableStreamsStoragePlugin(),
    ];

    const app = createApp(service);
    await applyPluginSchemas(db, plugins);

    const disposePlugins = await applyPluginsToApp(
      { app, db, service, bus, logger: noopLogger, env: {}, config: defaultServerConfig({}) },
      plugins,
    );

    try {
      const orgId = await service.createOrg("IntegrityOrg");
      const actorId = await service.createActor(orgId, "human", "admin");

      const admin: Principal = {
        actorId,
        orgId,
        scopes: [
          "channel:create",
          "channel:admin",
          "message:append",
          "grant:create",
          "audit:read",
          "org:admin",
          "webhook:subscribe",
          "webhook:read",
          "durable_stream:write",
          "durable_stream:read",
        ],
        provider: "oracle",
      };

      const channelId = await service.createChannel(admin, "main", "public");

      const ctx: IntegrityContext = {
        service,
        admin,
        orgId,
        actorId,
        channelId,
        appFetch: async (req) => app.fetch(req),
        markReach: (state) => {
          observe("reach", state);
        },
        recordFailure: (checkpoint, message) => {
          observe(checkpoint, message);
        },
      };

      const messageIds: string[] = [];

      for (let i = 0; i < plan.messageCount; i += 1) {
        const res = await service.appendMessage(admin, {
          streamId: channelId,
          streamType: "channel",
          parts: [{ type: "text", payload: { text: `msg-${i}` } }],
          idempotencyKey: `int-${i}`,
        });

        if (!("messageId" in res)) {
          throw new Error("expected appendMessage success for admin");
        }

        messageIds.push(res.messageId);
      }

      const lastId = messageIds.at(-1);

      if (lastId === undefined) {
        throw new Error("missing message");
      }

      if (plan.editLast) {
        await service.editMessage(admin, lastId, [{ type: "text", payload: { text: "edited" } }]);
        observe("reach", "edit-before-retry");
      }

      const redactedSlotPreserved = await verifyRedaction(ctx, messageIds, plan.redactIndex);

      const retry = await service.appendMessage(admin, {
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: `msg-${plan.messageCount - 1}` } }],
        idempotencyKey: `int-${plan.messageCount - 1}`,
      });

      const retryMatched =
        retry.messageId === lastId && retry.idempotent && retry.streamSeq === plan.messageCount;

      const label = (type: string, payload: JsonObject) => {
        const id = Predicate.isString(payload.messageId) ? payload.messageId : "";

        return `${type} ${messageIds.indexOf(id)}`;
      };

      const events = await service.subscribe(admin, channelId);
      const replay = events.map(({ type, payload, streamSeq }) => `${streamSeq} ${label(type, payload)}`);

      // The latest event belongs to another actor, so filtering after the limit loses an earlier change.
      await service.createActor(orgId, "agent", "other");

      const actorRows = await service.auditRows(orgId, { actorId, limit: Math.min(2, replay.length) });
      const tail = await service.auditRows(orgId, { actorId: "", limit: 2 });
      const allRows = await service.auditRows(orgId);
      const actorTail = actorRows.map(({ eventType, payload }) => label(eventType, payload));
      const unfilteredTail = tail.map(({ eventType, payload }) => label(eventType, payload));

      const auditEvents = allRows
        .filter(({ eventType }) => eventType.startsWith("message."))
        .map(({ eventType, payload }) => label(eventType, payload));

      const listed = await service.listMessages(admin, channelId, { streamType: "channel" });
      const streamSeqs = listed.map((m) => m.streamSeq);
      const beforeAudit = await service.verifyAuditChain(orgId);
      const auditValidBeforeTamper = beforeAudit.valid;

      const reRegisterCommandSucceeded = plan.reRegisterDisabledCommand
        ? await verifyReRegisterCommand(ctx)
        : true;

      const orphanedChannelRows = plan.deleteChannelCleanup
        ? await verifyDeleteChannelCleanup(ctx)
        : 0;

      const firstBadIndex = await verifyTamper(ctx, plan.tamper);

      const deleteOrgSucceeded = plan.deleteOrgWithPluginRows
        ? await verifyDeleteOrgWithPlugins(ctx)
        : true;

      observe("integrity", {
        streamSeqs,
        redactedSlotPreserved,
        auditValidBeforeTamper,
        firstBadIndex,
        auditEvents,
        replay,
        actorTail,
        unfilteredTail,
        retryMatched,
        reRegisterCommandSucceeded,
        orphanedChannelRows,
        deleteOrgSucceeded,
      });
    } finally {
      await disposePlugins();
      await app.dispose();
      await service.dispose();
      await close();
    }
  },
  check: (_plan, observations, expected) => {
    const actual = observations.find((o) => o.checkpoint === "integrity")?.value;

    return differs("integrity", "ml-streams-audit-integrity", actual, expected) ?? pass;
  },
  calibrations: [
    {
      name: "rejects a duplicate audited append after retry",
      law: "ml-streams-audit-integrity",
      history: { constructed: "edit and redact the same message before retry and payload tampering" },
      corrupt: (trace) => trace.map((obs) => {
        if (obs.checkpoint !== "integrity") {
          return obs;
        }

        const parsed = Schema.decodeUnknownResult(IntegrityObservationSchema)(obs.value);

        if (Result.isFailure(parsed)) {
          return obs;
        }

        const value = parsed.success;

        return { ...obs, value: { ...value, auditEvents: [...value.auditEvents, "message.appended 1"] } };
      }),
    },
    {
      name: "rejects undetected prevHash tampering",
      law: "ml-streams-audit-integrity",
      history: { constructed: "all integrity invariants exercised together" },
      corrupt: corruptIntegrityTrace,
    },
  ],
});
