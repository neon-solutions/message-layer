import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Arbitrary } from "fast-check";
import { array, boolean, constantFrom, integer, record } from "fast-check";
import { afterAll, describe, expect, it } from "vitest";
import {
  MessageLayer,
  NotFoundError,
  PermissionError,
  ValidationError,
  createPgliteDatabase,
} from "../../src/index.js";
import type { Principal } from "../../src/index.js";
import { encodeQueryCursor } from "../../src/core/messages-query-validation.js";
import { createServiceHarness } from "../helpers/harness.js";

const ADMIN_SCOPES = [
  "org:admin",
  "grant:create",
  "channel:create",
  "channel:admin",
  "channel:delete",
  "org:delete",
  "thread:create",
  "message:append",
  "command:invoke",
];

const makePrincipal = (orgId: string, actorId: string, scopes: string[] = []): Principal => ({
  orgId,
  actorId,
  scopes,
  provider: "test",
});

describe("cross-stream message query & unread summary oracles", () => {
  it("enforces exact privacy parity with assertCanReadStream across orgs, visibilities, and membership changes", async () => {
    const harness = await createServiceHarness();
    const { service } = harness;

    try {
      const orgA = await service.createOrg("org-a");
      const orgB = await service.createOrg("org-b");

      const adminA = await service.createActor(orgA, "human", "admin-a");
      const memberA = await service.createActor(orgA, "agent", "member-a");
      const outsiderA = await service.createActor(orgA, "agent", "outsider-a");
      const adminB = await service.createActor(orgB, "human", "admin-b");

      const pAdminA = makePrincipal(orgA, adminA, ADMIN_SCOPES);
      const pMemberA = makePrincipal(orgA, memberA);
      const pOutsiderA = makePrincipal(orgA, outsiderA);
      const pAdminB = makePrincipal(orgB, adminB, ADMIN_SCOPES);

      const pubCh = await service.createChannel(pAdminA, "general", "public");
      const privCh = await service.createChannel(pAdminA, "secret", "private");
      const orgBCh = await service.createChannel(pAdminB, "b-pub", "public");

      await service.addChannelMember(pAdminA, pubCh, memberA);
      await service.addChannelMember(pAdminA, privCh, memberA);

      for (const streamId of [pubCh, privCh]) {
        await service.createGrant(pAdminA, adminA, "channel", streamId, "message:append");
      }
      await service.createGrant(pAdminB, adminB, "channel", orgBCh, "message:append");

      const pubRoot = await service.appendMessage(pAdminA, {
        streamId: pubCh,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "public channel msg" } }],
        idempotencyKey: "pub-root",
      });
      const privRoot = await service.appendMessage(pAdminA, {
        streamId: privCh,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "private channel msg" } }],
        idempotencyKey: "priv-root",
      });
      await service.appendMessage(pAdminB, {
        streamId: orgBCh,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "org b msg" } }],
        idempotencyKey: "b-root",
      });

      const pubThreadInPub = await service.createThread(pAdminA, pubCh, pubRoot.messageId, "public");
      const privThreadInPub = await service.createThread(pAdminA, pubCh, pubRoot.messageId, "private");
      const privThreadInPriv = await service.createThread(pAdminA, privCh, privRoot.messageId, "private");

      for (const threadId of [pubThreadInPub, privThreadInPub, privThreadInPriv]) {
        await service.createGrant(pAdminA, adminA, "thread", threadId, "message:append");
        await service.appendMessage(pAdminA, {
          streamId: threadId,
          streamType: "thread",
          parts: [{ type: "text", payload: { text: `thread-${threadId}` } }],
          idempotencyKey: `msg-${threadId}`,
        });
      }

      const allStreams: readonly { id: string; type: "channel" | "thread" }[] = [
        { id: pubCh, type: "channel" },
        { id: privCh, type: "channel" },
        { id: orgBCh, type: "channel" },
        { id: pubThreadInPub, type: "thread" },
        { id: privThreadInPub, type: "thread" },
        { id: privThreadInPriv, type: "thread" },
      ];

      const assertParity = async (principal: Principal) => {
        const expectedReadable = new Set<string>();

        for (const stream of allStreams) {
          try {
            await service.assertCanReadStream(principal, stream.id, stream.type);
            expectedReadable.add(stream.id);
          } catch (error) {
            expect(error instanceof PermissionError || error instanceof NotFoundError).toBe(true);
          }
        }

        const queried = await service.queryMessages(principal, { limit: 100 });
        const summary = await service.getUnreadSummary(principal, { limit: 100 });

        expect(new Set(queried.messages.map((m) => m.streamId))).toEqual(expectedReadable);
        expect(new Set(summary.streams.map((s) => s.streamId))).toEqual(expectedReadable);
        expect(summary.totalUnread).toBe(queried.messages.length);
      };

      for (const principal of [pAdminA, pMemberA, pOutsiderA, pAdminB]) {
        await assertParity(principal);
      }

      // Outsider passing unreadable or cross-org channelId/streamIds gets 0 rows (no existence leak)
      expect(
        (await service.queryMessages(pOutsiderA, { channelId: privCh })).messages,
      ).toHaveLength(0);
      expect(
        (await service.queryMessages(pOutsiderA, { streamIds: [privCh, orgBCh, "missing"] }))
          .messages,
      ).toHaveLength(0);
      expect(
        (await service.getUnreadSummary(pOutsiderA, { channelId: orgBCh })).totalUnread,
      ).toBe(0);

      // scope: "member" excludes unjoined public channels and their threads
      const outsiderMemberScope = await service.queryMessages(pOutsiderA, { scope: "member" });
      expect(outsiderMemberScope.messages).toHaveLength(0);
      const memberScope = await service.queryMessages(pMemberA, { scope: "member" });
      expect(new Set(memberScope.messages.map((m) => m.streamId))).toEqual(
        new Set([pubCh, privCh, pubThreadInPub, privThreadInPub, privThreadInPriv]),
      );

      // Removing membership immediately revokes visibility across both primitives
      await service.removeChannelMember(pAdminA, privCh, memberA);
      await assertParity(pMemberA);

      // Unjoined public channel excluded under scope: "member" even after joining another channel
      const unjoinedPub = await service.createChannel(pAdminA, "announcements", "public");
      await service.createGrant(pAdminA, adminA, "channel", unjoinedPub, "message:append");
      await service.appendMessage(pAdminA, {
        streamId: unjoinedPub,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "announcement" } }],
        idempotencyKey: "ann-1",
      });
      const memberSummary = await service.getUnreadSummary(pMemberA, { scope: "member" });
      expect(memberSummary.streams.map((s) => s.streamId)).not.toContain(unjoinedPub);
      const readableSummary = await service.getUnreadSummary(pMemberA, { scope: "readable" });
      expect(readableSummary.streams.map((s) => s.streamId)).toContain(unjoinedPub);
    } finally {
      await harness.close();
    }
  });

  it("supports watermarks, targetActorId, mentions, command owner+name correlation, partTypes, time windows, and zero duplication", async () => {
    const harness = await createServiceHarness();
    const { service } = harness;

    try {
      const orgId = await service.createOrg("factory-org");
      const human = await service.createActor(orgId, "human", "andre");
      const botA = await service.createActor(orgId, "agent", "botA");
      const botB = await service.createActor(orgId, "agent", "botB");

      const pHuman = makePrincipal(orgId, human, ADMIN_SCOPES);
      const pBotA = makePrincipal(orgId, botA);
      const pBotB = makePrincipal(orgId, botB);

      const pubCh = await service.createChannel(pHuman, "dev", "public");
      const privCh = await service.createChannel(pHuman, "private-ops", "private");

      await service.createGrant(pHuman, human, "channel", pubCh, "message:append");
      await service.createGrant(pHuman, human, "channel", pubCh, "command:invoke");
      await service.createGrant(pHuman, human, "channel", privCh, "message:append");
      await service.createGrant(pHuman, human, "channel", privCh, "command:invoke");
      await service.createGrant(pHuman, botA, "channel", pubCh, "message:append");
      await service.createGrant(pHuman, botA, "org", null, "command:register");
      await service.createGrant(pHuman, botB, "org", null, "command:register");

      const cmdDeployA = await service.registerCommand(pBotA, { name: "deploy" });
      const cmdDeployB = await service.registerCommand(pBotB, { name: "deploy" });
      const cmdStatusA = await service.registerCommand(pBotA, { name: "status" });

      for (const cmd of [cmdDeployA, cmdDeployB, cmdStatusA]) {
        await service.resolvePermissionRequest(pHuman, cmd.requestId, true);
      }

      // Msg 1: plain text from human
      const m1 = await service.appendMessage(pHuman, {
        streamId: pubCh,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "hello" } }],
        idempotencyKey: "m1",
      });

      // Msg 2: mentions botA twice + invokes botA:status (tests zero row duplication!)
      const m2 = await service.appendMessage(pHuman, {
        streamId: pubCh,
        streamType: "channel",
        parts: [
          { type: "mention", payload: { actorId: botA, label: "@botA" } },
          { type: "mention", payload: { actorId: botA, label: "@botA again" } },
          { type: "command", payload: { command: "botA:status", args: {} } },
        ],
        idempotencyKey: "m2",
      });

      // Msg 3: invokes botA:status AND botB:deploy on SAME message!
      // Querying { commandOwnerActorId: botA, commandName: "deploy" } MUST NOT match m3!
      const m3 = await service.appendMessage(pHuman, {
        streamId: pubCh,
        streamType: "channel",
        parts: [
          { type: "command", payload: { command: "botA:status", args: {} } },
          { type: "command", payload: { command: "botB:deploy", args: {} } },
        ],
        idempotencyKey: "m3",
      });

      // Msg 4: botA's own message mentioning botA + approval_request part
      const m4 = await service.appendMessage(pBotA, {
        streamId: pubCh,
        streamType: "channel",
        parts: [
          { type: "mention", payload: { actorId: botA } },
          {
            type: "approval_request",
            payload: { requestId: "req-1", toolName: "merge", toolCallId: "tc-1", args: {} },
          },
        ],
        idempotencyKey: "m4",
      });

      // Msg 5: thread under pubCh invoking botA:deploy (long form)
      const threadId = await service.createThread(pHuman, pubCh, m1.messageId, "public");
      await service.createGrant(pHuman, human, "thread", threadId, "message:append");
      await service.createGrant(pHuman, human, "thread", threadId, "command:invoke");
      const m5 = await service.appendMessage(pHuman, {
        streamId: threadId,
        streamType: "thread",
        parts: [{ type: "command", payload: { command: "botA:deploy", args: { env: "prod" } } }],
        idempotencyKey: "m5",
      });

      // Msg 6: org-scoped command owned by botA invoked inside privCh where botA is NOT a member
      await service.appendMessage(pHuman, {
        streamId: privCh,
        streamType: "channel",
        parts: [{ type: "command", payload: { command: "botA:deploy", args: {} } }],
        idempotencyKey: "m6",
      });

      // targetActorId=botA with excludeSelf=true returns m2, m3, m5 (never m4 self, never m6 private!)
      const botATargeted = await service.queryMessages(pBotA, {
        unread: "ack",
        targetActorId: botA,
        excludeSelf: true,
      });
      expect(botATargeted.messages.map((m) => m.id)).toEqual([
        m2.messageId,
        m3.messageId,
        m5.messageId,
      ]);

      // Summary matches count with zero duplication even though m2 had 3 matching targets
      const botASummary = await service.getUnreadSummary(pBotA, {
        unread: "ack",
        targetActorId: botA,
        excludeSelf: true,
      });
      expect(botASummary.totalUnread).toBe(3);
      expect(botASummary.totalStreams).toBe(2);
      expect(botASummary.streams.find((s) => s.streamId === pubCh)?.unreadCount).toBe(2);
      expect(botASummary.streams.find((s) => s.streamId === threadId)?.unreadCount).toBe(1);

      // Summary limit caps streams array while preserving org-wide totalUnread and totalStreams
      const truncatedSummary = await service.getUnreadSummary(pBotA, {
        unread: "ack",
        targetActorId: botA,
        excludeSelf: true,
        limit: 1,
      });
      expect(truncatedSummary.streams).toHaveLength(1);
      expect(truncatedSummary.totalUnread).toBe(3);
      expect(truncatedSummary.totalStreams).toBe(2);

      // Combined commandOwnerActorId + commandName matches ONLY the SAME command row (m5, NOT m3!)
      const botADeploy = await service.queryMessages(pBotA, {
        commandOwnerActorId: botA,
        commandName: "deploy",
      });
      expect(botADeploy.messages.map((m) => m.id)).toEqual([m5.messageId]);

      // commandName alone finds both m3 (botB:deploy) and m5 (botA:deploy)
      const anyDeploy = await service.queryMessages(pBotA, { commandName: "deploy" });
      expect(anyDeploy.messages.map((m) => m.id)).toEqual([m3.messageId, m5.messageId]);

      // mentionedActorId finds m2 and m4 (m4 excluded when excludeActorId=botA)
      expect(
        (await service.queryMessages(pBotA, { mentionedActorId: botA })).messages.map((m) => m.id),
      ).toEqual([m2.messageId, m4.messageId]);
      expect(
        (
          await service.queryMessages(pBotA, {
            mentionedActorId: botA,
            excludeActorId: botA,
          })
        ).messages.map((m) => m.id),
      ).toEqual([m2.messageId]);

      // partTypes + authorActorId + channelId + streamTypes
      expect(
        (await service.queryMessages(pBotA, { partTypes: ["approval_request"] })).messages.map(
          (m) => m.id,
        ),
      ).toEqual([m4.messageId]);
      expect(
        (
          await service.queryMessages(pBotA, {
            channelId: pubCh,
            streamTypes: ["thread"],
            authorActorId: human,
          })
        ).messages.map((m) => m.id),
      ).toEqual([m5.messageId]);

      // Watermarks: seen vs ack diverge independently
      await service.updateCursor(pBotA, pubCh, m3.streamSeq, m1.streamSeq);
      expect(
        (await service.queryMessages(pBotA, { unread: "seen", streamIds: [pubCh] })).messages.map(
          (m) => m.id,
        ),
      ).toEqual([m4.messageId]);
      expect(
        (await service.queryMessages(pBotA, { unread: "ack", streamIds: [pubCh] })).messages.map(
          (m) => m.id,
        ),
      ).toEqual([m2.messageId, m3.messageId, m4.messageId]);

      const seenSummary = await service.getUnreadSummary(pBotA, {
        unread: "seen",
        streamIds: [pubCh, pubCh],
      });
      expect(seenSummary.streams[0]?.cursorSeq).toBe(m3.streamSeq);
      expect(seenSummary.streams[0]?.latestSeq).toBe(m4.streamSeq);
      expect(seenSummary.totalUnread).toBe(1);

      // Time range filters (including timezone offset normalization)
      const allPub = await service.queryMessages(pBotA, { streamIds: [pubCh] });
      const firstTs = allPub.messages[0]!.createdAt;
      const offsetFuture = new Date(Date.parse(firstTs) + 60_000).toISOString().replace("Z", "+00:00");
      const offsetPast = new Date(Date.parse(firstTs) - 60_000).toISOString();
      expect(
        (
          await service.queryMessages(pBotA, {
            streamIds: [pubCh],
            since: offsetPast,
            until: offsetFuture,
          })
        ).messages,
      ).toHaveLength(4);
      expect(
        (await service.queryMessages(pBotA, { streamIds: [pubCh], since: offsetFuture })).messages,
      ).toHaveLength(0);

      // Empty array filters short-circuit cleanly
      expect((await service.queryMessages(pBotA, { streamIds: [] })).messages).toEqual([]);
      expect((await service.queryMessages(pBotA, { streamTypes: [] })).messages).toEqual([]);
      expect((await service.queryMessages(pBotA, { partTypes: [] })).messages).toEqual([]);
      expect((await service.getUnreadSummary(pBotA, { partTypes: [] })).totalUnread).toBe(0);

      // botB sees its own deploy command in m3
      expect(
        (await service.queryMessages(pBotB, { commandOwnerActorId: botB })).messages.map(
          (m) => m.id,
        ),
      ).toEqual([m3.messageId]);
    } finally {
      await harness.close();
    }
  });

  it("cleans up message_targets on redact, channel delete, and org delete, and backfills legacy rows identically", async () => {
    const tmpDir = mkdtempSync(join(tmpdir(), "ml-backfill-"));
    let db = await createPgliteDatabase(tmpDir);
    let service = new MessageLayer(db);

    try {
      const orgId = await service.createOrg("lifecycle-org");
      const admin = await service.createActor(orgId, "human", "admin");
      const bot = await service.createActor(orgId, "agent", "bot");
      const pAdmin = makePrincipal(orgId, admin, ADMIN_SCOPES);
      const pBot = makePrincipal(orgId, bot);

      const ch1 = await service.createChannel(pAdmin, "ch1", "public");
      const ch2 = await service.createChannel(pAdmin, "ch2", "public");
      await service.createGrant(pAdmin, admin, "channel", ch1, "message:append");
      await service.createGrant(pAdmin, admin, "channel", ch1, "command:invoke");
      await service.createGrant(pAdmin, admin, "channel", ch2, "message:append");
      await service.createGrant(pAdmin, bot, "org", null, "command:register");
      const shipCmd = await service.registerCommand(pBot, { name: "ship" });
      await service.resolvePermissionRequest(pAdmin, shipCmd.requestId, true);

      const m1 = await service.appendMessage(pAdmin, {
        streamId: ch1,
        streamType: "channel",
        parts: [
          { type: "mention", payload: { actorId: bot } },
          { type: "command", payload: { command: "bot:ship", args: {} } },
        ],
        idempotencyKey: "k1",
      });

      const m2 = await service.appendMessage(pAdmin, {
        streamId: ch1,
        streamType: "channel",
        parts: ["\tship\n", "ci:bot:ship", ":bot : ship", "ci:bot:"].map((command) => ({
          type: "command" as const,
          payload: { command, args: {} },
        })),
        idempotencyKey: "k2",
      });

      await service.appendMessage(pAdmin, {
        streamId: ch2,
        streamType: "channel",
        parts: [{ type: "mention", payload: { actorId: bot } }],
        idempotencyKey: "k3",
      });

      // Snapshot freshly written message_targets for m1 and m2, then wipe & test idempotent backfill
      const beforeRows = await db.query(
        "SELECT org_id, message_id, stream_id, part_index, target_kind, target_actor_id, command_id, command_name FROM message_targets ORDER BY message_id, part_index, target_kind",
      );
      expect(beforeRows.rows.map((row) => String(row.command_name)).sort()).toEqual([
        "bot:", "null", "null", "ship", "ship", "ship", "ship",
      ]);

      await db.query("DELETE FROM message_targets");
      expect((await db.query("SELECT id FROM message_targets")).rows).toHaveLength(0);

      // Re-open the same persistent DB twice (simulating upgrade + idempotent rolling-deploy re-migrate)
      await service.dispose();
      await db.close?.();
      db = await createPgliteDatabase(tmpDir);
      await db.close?.();
      db = await createPgliteDatabase(tmpDir);
      service = new MessageLayer(db);

      const afterRows = await db.query(
        "SELECT org_id, message_id, stream_id, part_index, target_kind, target_actor_id, command_id, command_name FROM message_targets ORDER BY message_id, part_index, target_kind",
      );
      expect(afterRows.rows).toEqual(beforeRows.rows);

      // Redact m1 -> removes message_targets & hides from default query, shows tombstone if includeRedacted: true
      await service.redactMessage(pAdmin, m1.messageId, "cleanup");
      expect(
        (await db.query("SELECT id FROM message_targets WHERE message_id=?", [m1.messageId])).rows,
      ).toHaveLength(0);
      expect(
        (await service.queryMessages(pBot, { streamIds: [ch1] })).messages.map((m) => m.id),
      ).toEqual([m2.messageId]);
      const withRedacted = await service.queryMessages(pBot, {
        streamIds: [ch1],
        includeRedacted: true,
      });
      expect(withRedacted.messages.map((m) => m.id)).toEqual([m1.messageId, m2.messageId]);
      expect(withRedacted.messages[0]?.redacted).toBe(true);
      expect(withRedacted.messages[0]?.parts).toEqual([]);

      // Delete ch1 -> purges ch1's message_targets while preserving ch2's
      await service.deleteChannel(pAdmin, ch1);
      expect(
        (await db.query("SELECT id FROM message_targets WHERE stream_id=?", [ch1])).rows,
      ).toHaveLength(0);
      expect(
        (await db.query("SELECT id FROM message_targets WHERE stream_id=?", [ch2])).rows,
      ).toHaveLength(1);

      // Delete org -> purges all remaining message_targets
      await service.deleteOrg(pAdmin, orgId);
      expect(
        (await db.query("SELECT id FROM message_targets WHERE org_id=?", [orgId])).rows,
      ).toHaveLength(0);
    } finally {
      await service.dispose();
      await db.close?.();
      rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("paginates completely in asc and desc order across identical and distinct timestamps and validates all inputs", async () => {
    let currentTimeMs = Date.parse("2026-06-01T12:00:00.000Z");
    const db = await createPgliteDatabase("memory://");
    const service = new MessageLayer(db, {
      now: () => new Date(currentTimeMs),
    });

    try {
      const orgId = await service.createOrg("page-org");
      const actor = await service.createActor(orgId, "human", "alice");
      const pAlice = makePrincipal(orgId, actor, ADMIN_SCOPES);

      const chA = await service.createChannel(pAlice, "a", "public");
      const chB = await service.createChannel(pAlice, "b", "public");
      await service.createGrant(pAlice, actor, "channel", chA, "message:append");
      await service.createGrant(pAlice, actor, "channel", chB, "message:append");

      // Messages 0,1,2 share t0 (tie-breaking on streamId, streamSeq); messages 3 and 4 advance to t0+1s and t0+2s
      const offsetsMs = [0, 0, 0, 1000, 2000];
      const baseMs = currentTimeMs;

      for (const [i, offset] of offsetsMs.entries()) {
        currentTimeMs = baseMs + offset;
        await service.appendMessage(pAlice, {
          streamId: i % 2 === 0 ? chA : chB,
          streamType: "channel",
          parts: [{ type: "text", payload: { text: `msg-${i}` } }],
          idempotencyKey: `page-${i}`,
        });
      }

      // The database clock stores milliseconds. A lower bound one nanosecond
      // later excludes all three messages at t0, even with a timezone offset.
      const since = "2026-06-01T05:00:00.000000001-07:00";
      const until = "2026-06-01T12:00:01.000000001Z";
      const bounds = { since, until, streamIds: [chA, chB] };
      const window = await service.queryMessages(pAlice, bounds);
      const summary = await service.getUnreadSummary(pAlice, bounds);
      const exact = await service.queryMessages(pAlice, {
        since: "2026-06-01T12:00:00.000000000Z",
        until: "2026-06-01T12:00:00.000000001Z",
      });

      expect(window.messages.map((message) => message.createdAt)).toStrictEqual(["2026-06-01T12:00:01.000Z"]);
      expect(summary.totalUnread).toBe(1);
      expect(exact.messages).toHaveLength(3);

      const pastLastMillisecond = await service.queryMessages(pAlice, {
        since: "9999-12-31T23:59:59.999999999Z",
      });
      const pastLastYear = await service.getUnreadSummary(pAlice, {
        until: "9999-12-31T23:59:59-01:00",
      });

      expect(pastLastMillisecond.messages).toHaveLength(0);
      expect(pastLastYear.totalUnread).toBe(5);

      // Page-order ack loop across 20 messages sharing the exact same timestamp in one stream must not drop any message
      const chTied = await service.createChannel(pAlice, "tied", "public");
      await service.createGrant(pAlice, actor, "channel", chTied, "message:append");
      const tiedClock = currentTimeMs;

      for (let i = 1; i <= 20; i++) {
        currentTimeMs = tiedClock;
        await service.appendMessage(pAlice, {
          streamId: chTied,
          streamType: "channel",
          parts: [{ type: "text", payload: { text: `tied-${i}` } }],
          idempotencyKey: `tied-${i}`,
        });
      }

      const ackedSeqs: number[] = [];
      let ackGuard = 0;

      while (ackGuard++ < 20) {
        const unreadPage = await service.queryMessages(pAlice, {
          streamIds: [chTied],
          unread: "ack",
          order: "asc",
          limit: 3,
        });

        if (unreadPage.messages.length === 0) {
          break;
        }

        for (const msg of unreadPage.messages) {
          ackedSeqs.push(msg.streamSeq);
          await service.updateCursor(pAlice, msg.streamId, msg.streamSeq, msg.streamSeq);
        }
      }

      expect(ackedSeqs).toEqual(Array.from({ length: 20 }, (_, idx) => idx + 1));

      for (const order of ["asc", "desc"] as const) {
        const full = await service.queryMessages(pAlice, {
          streamIds: [chA, chB],
          order,
          limit: 50,
        });
        expect(full.messages).toHaveLength(5);
        expect(new Set(full.messages.map((m) => m.createdAt)).size).toBe(3);
        expect(full.hasMore).toBe(false);
        expect(full.nextCursor).toBeNull();

        for (const pageSize of [1, 2, 3]) {
          const collected: string[] = [];
          let cursor: string | undefined;
          let guard = 0;

          while (guard++ < 20) {
            const page = await service.queryMessages(pAlice, {
              streamIds: [chA, chB],
              order,
              limit: pageSize,
              cursor,
            });
            collected.push(...page.messages.map((m) => m.id));

            if (!page.hasMore) {
              expect(page.nextCursor).toBeNull();
              break;
            }

            expect(page.nextCursor).not.toBeNull();
            cursor = page.nextCursor ?? undefined;
          }

          expect(collected).toEqual(full.messages.map((m) => m.id));
        }
      }

      // Validation errors
      const ascPage = await service.queryMessages(pAlice, { order: "asc", limit: 2 });
      expect(ascPage.nextCursor).not.toBeNull();

      await expect(
        service.queryMessages(pAlice, { order: "desc", cursor: ascPage.nextCursor ?? "" }),
      ).rejects.toBeInstanceOf(ValidationError);
      await expect(service.queryMessages(pAlice, { cursor: "" })).rejects.toBeInstanceOf(
        ValidationError,
      );
      await expect(service.queryMessages(pAlice, { cursor: "not-valid-json" })).rejects.toBeInstanceOf(
        ValidationError,
      );
      await expect(
        service.queryMessages(pAlice, {
          order: "asc",
          cursor: encodeQueryCursor({
            createdAt: "2026-06-01T12:00:00.000Z",
            streamId: "ch-1",
            streamSeq: 1,
            order: "desc",
          }),
        }),
      ).rejects.toBeInstanceOf(ValidationError);

      await expect(service.queryMessages(pAlice, { limit: 0 })).rejects.toBeInstanceOf(
        ValidationError,
      );
      await expect(service.queryMessages(pAlice, { limit: 501 })).rejects.toBeInstanceOf(
        ValidationError,
      );
      await expect(service.queryMessages(pAlice, { limit: 1.5 })).rejects.toBeInstanceOf(
        ValidationError,
      );
      await expect(service.queryMessages(pAlice, { since: "not-a-date" })).rejects.toBeInstanceOf(
        ValidationError,
      );
      await expect(
        service.queryMessages(pAlice, { since: "June 1, 2026" }),
      ).rejects.toBeInstanceOf(ValidationError);
      await expect(
        service.queryMessages(pAlice, { since: "2026-02-30T12:00:00Z" }),
      ).rejects.toBeInstanceOf(ValidationError);
      await expect(
        service.queryMessages(pAlice, { since: "2026-06-01T24:00:00Z" }),
      ).rejects.toBeInstanceOf(ValidationError);
      await expect(
        service.queryMessages(pAlice, { since: "2026-06-01T12:00:00+25:00" }),
      ).rejects.toBeInstanceOf(ValidationError);

      // Years 0000-0099 (such as Go's zero time.Time) remain valid ISO-8601 timestamps
      const zeroTimePage = await service.queryMessages(pAlice, {
        streamIds: [chA],
        since: "0001-01-01T00:00:00Z",
      });
      expect(zeroTimePage.messages.length).toBeGreaterThan(0);
      await expect(service.queryMessages(pAlice, { channelId: "   " })).rejects.toBeInstanceOf(
        ValidationError,
      );
      await expect(service.queryMessages(pAlice, { commandName: "   " })).rejects.toBeInstanceOf(
        ValidationError,
      );
      await expect(
        service.queryMessages(pAlice, { commandName: "bot:deploy" }),
      ).rejects.toBeInstanceOf(ValidationError);
      await expect(service.queryMessages(pAlice, { streamIds: ["  "] })).rejects.toBeInstanceOf(
        ValidationError,
      );
      await expect(
        service.queryMessages(pAlice, {
          streamIds: Array.from({ length: 101 }, (_, idx) => `s-${idx}`),
        }),
      ).rejects.toBeInstanceOf(ValidationError);
      await expect(
        service.queryMessages(pAlice, {
          // @ts-expect-error runtime validation check
          scope: "invalid",
        }),
      ).rejects.toBeInstanceOf(ValidationError);
      await expect(
        service.getUnreadSummary(pAlice, {
          // @ts-expect-error runtime validation check
          unread: "invalid",
        }),
      ).rejects.toBeInstanceOf(ValidationError);
    } finally {
      await service.dispose();
      await db.close?.();
    }
  });
});

// The first page is read before the mutations. Its cursor still names a
// position if the message at that position is later hidden or redacted.
const PAGE_LAW = "ml-unread-continuation";
const BASE = Date.UTC(2026, 0, 1);
const slots = Array.from({ length: 9 }, (_, index) => index);
const streamOf = (slot: number) => Math.floor(slot / 3);
const seqOf = (slot: number) => (slot % 3) + 1;
const createdAt = (slot: number) => new Date(BASE + streamOf(slot)).toISOString();

type PageHistory = {
  readonly order: "asc" | "desc";
  readonly limit: number;
  readonly unread: "seen" | "ack";
  readonly targeted: boolean;
  readonly includeRedacted: boolean;
  readonly membership: "keep" | "leave" | "rejoin";
  readonly changes: readonly {
    readonly slot: number;
    readonly kind: "edit" | "redact" | "see" | "ack";
  }[];
};

const pageHistory: Arbitrary<PageHistory> = record({
  order: constantFrom("asc", "desc"),
  limit: integer({ min: 1, max: 3 }),
  unread: constantFrom("seen", "ack"),
  targeted: boolean(),
  includeRedacted: boolean(),
  membership: constantFrom("keep", "leave", "rejoin"),
  changes: array(record({
    slot: integer({ min: 0, max: 8 }),
    kind: constantFrom("edit", "redact", "see", "ack"),
  }), { minLength: 1, maxLength: 6 }),
});

const pageModel = (history: PageHistory) => {
  const { order, limit, targeted, includeRedacted, membership, unread, changes } = history;
  const marks = [0, 0, 0];
  const edited = new Set<number>();
  const redacted = new Set<number>();

  for (const { slot, kind } of changes) {
    if (kind === "edit" && !redacted.has(slot)) {
      edited.add(slot);
    } else if (kind === "redact") {
      redacted.add(slot);
    } else if (kind === "ack" || (kind === "see" && unread === "seen")) {
      marks[streamOf(slot)] = Math.max(marks[streamOf(slot)]!, seqOf(slot));
    }
  }

  const ordered = order === "asc" ? slots : slots.toReversed();
  const matches = (slot: number) =>
    (membership !== "leave" || streamOf(slot) === 0) &&
    seqOf(slot) > marks[streamOf(slot)]! &&
    (!redacted.has(slot) || includeRedacted) &&
    (!targeted || (!edited.has(slot) && !redacted.has(slot)));
  const remaining = ordered.slice(limit).filter((slot) => matches(slot));
  const partsAt = (slot: number) => {
    if (redacted.has(slot)) {
      return [];
    }

    return edited.has(slot) ? ["text"] : ["mention", "mention"];
  };
  const summary = [2, 1, 0].flatMap((stream) => {
    const unreadSlots = slots.filter((slot) => streamOf(slot) === stream && matches(slot));
    const latest = unreadSlots.at(-1);

    return latest === undefined ? [] : [{
      stream,
      cursorSeq: marks[stream],
      unreadCount: unreadSlots.length,
      latestSeq: seqOf(latest),
      latestCreatedAt: createdAt(latest),
    }];
  });

  return {
    first: ordered.slice(0, limit),
    continuation: remaining.map((slot) => ({
      slot,
      seq: seqOf(slot),
      createdAt: createdAt(slot),
      edited: edited.has(slot),
      redacted: redacted.has(slot),
      parts: partsAt(slot),
    })),
    summary: {
      unread,
      totalUnread: ordered.filter((slot) => matches(slot)).length,
      totalStreams: summary.length,
      streams: summary.slice(0, limit),
    },
  };
};

let pageDb: ReturnType<typeof createPgliteDatabase> | undefined = undefined;

afterAll(async () => {
  const db = await pageDb;

  await db?.close?.();
});

const readPages = async (history: PageHistory) => {
  pageDb ??= createPgliteDatabase();
  let time = BASE;
  const service = new MessageLayer(await pageDb, { now: () => new Date(time) });

  try {
    const org = await service.createOrg("Pages");
    const author = makePrincipal(org, await service.createActor(org, "human", "author"), ADMIN_SCOPES);
    const reader = makePrincipal(org, await service.createActor(org, "agent", "reader"));
    const general = await service.createChannel(author, "general", "public");
    const secret = await service.createChannel(author, "secret", "private");
    await service.addChannelMember(author, secret, reader.actorId);

    const streams = [general, secret];
    const ids: string[] = [];
    const mention = { type: "mention", payload: { actorId: reader.actorId } } as const;

    for (const slot of slots) {
      time = BASE + streamOf(slot);

      if (slot === 6) {
        streams.push(await service.createThread(author, secret, ids[3]!, "private"));
      }

      const message = await service.appendMessage(author, {
        streamId: streams[streamOf(slot)]!,
        streamType: slot < 6 ? "channel" : "thread",
        parts: [mention, mention],
        idempotencyKey: String(slot),
      });

      if (!("messageId" in message)) {
        throw new Error("seed message refused");
      }

      ids.push(message.messageId);
    }

    const { unread, limit, includeRedacted, order, membership, changes } = history;
    const filter = {
      unread,
      limit,
      includeRedacted,
      targetActorId: history.targeted ? reader.actorId : undefined,
    };
    const first = await service.queryMessages(reader, { ...filter, order });
    const cursors = streams.map(() => ({ seen: 0, ack: 0 }));
    const redacted = new Set<number>();

    for (const { slot, kind } of changes) {
      time += 1;

      const index = streamOf(slot);
      const cursor = cursors[index]!;

      switch (kind) {
        case "redact":
          await service.redactMessage(author, ids[slot]!);
          redacted.add(slot);
          break;
        case "edit": {
          const edit = service.editMessage(author, ids[slot]!, [
            { type: "text", payload: { text: "edited" } },
          ]);

          if (redacted.has(slot)) {
            await expect(edit).rejects.toBeInstanceOf(ValidationError);
          } else {
            await edit;
          }
          break;
        }
        case "see":
        case "ack":
          cursor.seen = Math.max(cursor.seen, seqOf(slot));

          if (kind === "ack") {
            cursor.ack = Math.max(cursor.ack, seqOf(slot));
          }

          await service.updateCursor(reader, streams[index]!, cursor.seen, cursor.ack);
          break;
      }
    }

    if (membership !== "keep") {
      await service.removeChannelMember(author, secret, reader.actorId);
    }

    if (membership === "rejoin") {
      await service.addChannelMember(author, secret, reader.actorId);
    }

    const continuation = [];
    let page = first;

    while (page.hasMore) {
      if (page.nextCursor === null || page.messages.length !== limit || continuation.length >= slots.length) {
        throw new Error("invalid or nonterminating page");
      }

      page = await service.queryMessages(reader, { ...filter, order, cursor: page.nextCursor });
      continuation.push(...page.messages.map((message) => ({
        slot: ids.indexOf(message.id),
        seq: message.streamSeq,
        createdAt: message.createdAt,
        edited: message.editedAt !== null,
        redacted: message.redacted,
        parts: message.parts.map((part) => part.type),
      })));
    }

    if (!first.hasMore || page.nextCursor !== null || page.messages.length > limit) {
      throw new Error("invalid cursor boundary");
    }

    const summary = await service.getUnreadSummary(reader, filter);

    return {
      first: first.messages.map((message) => ids.indexOf(message.id)),
      continuation,
      summary: {
        ...summary,
        streams: summary.streams.map(({ streamId, cursorSeq, unreadCount, latestSeq, latestCreatedAt }) => ({
          stream: streams.indexOf(streamId), cursorSeq, unreadCount, latestSeq, latestCreatedAt,
        })),
      },
    };
  } finally {
    await service.dispose();
  }
};

const pageCases: readonly PageHistory[] = [
  {
    order: "asc", limit: 1, unread: "ack", targeted: true, includeRedacted: true, membership: "leave",
    changes: [{ kind: "redact", slot: 0 }, { kind: "edit", slot: 1 }, { kind: "see", slot: 2 }],
  },
  {
    order: "desc", limit: 2, unread: "seen", targeted: false, includeRedacted: true, membership: "rejoin",
    changes: [
      { kind: "see", slot: 3 }, { kind: "edit", slot: 6 },
      { kind: "redact", slot: 6 }, { kind: "edit", slot: 6 },
    ],
  },
  {
    order: "asc", limit: 3, unread: "ack", targeted: true, includeRedacted: false, membership: "keep",
    changes: [{ kind: "ack", slot: 3 }, { kind: "edit", slot: 5 }, { kind: "redact", slot: 7 }],
  },
];

oracleProperty({
  id: PAGE_LAW,
  law: {
    statement: "An unread page continues after the original position under current visibility, targets and cursors. Summary totals count all current matches.",
    authority: "docs/spec/http-api.md (GET /v1/messages, GET /v1/unread, POST /v1/messages/:messageId/edit)",
    limits: "Two channels and one private thread. Membership changes between pages.",
  },
  owns: ["src/core/messages-query.ts", "src/core/messages-query-sql.ts"],
  histories: {
    arbitrary: pageHistory,
    fixedSeeds: [7, 2026],
    runs: 20,
    states: pageCases.map(({ membership }) => membership),
    constructed: pageCases.map((history) => ({
      name: history.membership,
      enters: [history.membership],
      build: () => history,
    })),
    bases: 1,
  },
  reached: (history) => new Set([history.membership]),
  model: pageModel,
  driver: async (history, observe) => observe("pages", await readPages(history)),
  check: (_, trace, expected) => differs("pages", PAGE_LAW, trace.at(0)?.value, expected) ?? pass,
  calibrations: [{
    name: "rejects a continuation that hides the last unread mention",
    law: PAGE_LAW,
    history: { constructed: "leave" },
    corrupt: (trace) => trace.map((observation) => ({
      ...observation, value: { ...pageModel(pageCases[0]!), continuation: [] },
    })),
  }],
});
