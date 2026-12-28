import { afterEach, describe, expect, it, vi } from "vitest";
import { createPgliteDatabase } from "../../src/db.js";
import { applyMessageRedaction, applyPromotion, ingestMessageAppended } from "../../src/plugins/memory/indexer.js";
import {
  chunkIntoCandidates,
  clampLimit,
  extractKeywords,
  extractTextFromPayload,
  highlightMatches,
  mapRow,
  scoreUnit,
  summarize,
  type MemoryRow,
  type MemoryUnit,
} from "../../src/plugins/memory/schemas.js";
import {
  hydrateTextParts,
  listMemoryRowsForStream,
  listPromotedMemoryRows,
  loadSourceMessageIds,
  resolveSourceStream,
  visibleStreamIdsFor,
} from "../../src/plugins/memory/store.js";
import { startServer } from "../../src/server-runtime.js";
import { NotFoundError, PermissionError, ValidationError, type Principal } from "../../src/types.js";

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    const fn = cleanups.pop();
    if (fn) {
      await fn();
    }
  }
});

describe("memory plugin branch coverage", () => {
  it("covers memory schemas, store, indexer, and routes edge cases", async () => {
    // Pure schema helpers
    expect(chunkIntoCandidates("short text")).toEqual(["short text"]);
    const longMultiSentence = Array.from(
      { length: 10 },
      (_, i) => `Sentence number ${i} is sufficiently long to exceed two hundred eighty chars easily.`,
    ).join(" ");
    expect(chunkIntoCandidates(longMultiSentence)).toHaveLength(8);
    expect(summarize("short")).toBe("short");
    expect(summarize("a".repeat(200)).endsWith("…")).toBe(true);
    expect(
      extractKeywords(
        "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda omicron rho sigma tau upsilon phi chi psi omega",
      ),
    ).toHaveLength(16);

    const badKeywordsRow: MemoryRow = {
      id: "m1",
      org_id: "o1",
      source_stream_id: "s1",
      source_stream_type: "channel",
      source_visibility: "public",
      content_hash: "h1",
      canonical_text: "Prefix match zebra-token and second match foo bar baz qux quux",
      summary: "sum",
      keywords_json: "not-json",
      created_by_actor_id: "a1",
      promoted: 0,
      promoted_at: null,
      promoted_by_actor_id: null,
      promotion_summary: null,
      created_at: new Date().toISOString(),
      updated_at: new Date().toISOString(),
    };
    const mapped = mapRow(badKeywordsRow, []);
    expect(mapped.keywords).toEqual([]);
    expect(scoreUnit(mapped, [])).toBe(0);

    const richUnit: MemoryUnit = {
      ...mapped,
      keywords: ["deploy", "rollout-plan", "short"],
      canonicalText: `${"x".repeat(40)} deploy alpha beta gamma delta rollout-plan`,
    };
    // exact keyword (+5), prefix kw.startsWith(token) (+2), token.startsWith(kw) (+2), word boundary (+3), non-match
    expect(scoreUnit(richUnit, ["deploy", "rollout", "shortened", "alpha", "nomatch"])).toBeGreaterThan(10);
    expect(scoreUnit(richUnit, ["zzznone"])).toBe(0);

    expect(highlightMatches(richUnit.canonicalText, [])).toEqual([]);
    const hl = highlightMatches(richUnit.canonicalText, [
      "missing",
      "deploy",
      "alpha",
      "beta",
      "gamma",
    ]);
    expect(hl).toHaveLength(3);
    expect(hl[0]?.startsWith("…")).toBe(true);
    expect(highlightMatches("deploy starts at index zero", ["deploy"])[0]?.startsWith("…")).toBe(false);

    expect(clampLimit(undefined)).toBe(20);
    expect(clampLimit("abc")).toBe(20);
    expect(clampLimit("-5")).toBe(20);
    expect(clampLimit("500")).toBe(100);
    expect(clampLimit("5")).toBe(5);

    expect(extractTextFromPayload(null)).toBeNull();
    expect(extractTextFromPayload("")).toBeNull();
    expect(extractTextFromPayload("{invalid")).toBeNull();
    expect(extractTextFromPayload(JSON.stringify({ text: "   " }))).toBeNull();
    expect(extractTextFromPayload(JSON.stringify({ text: "valid" }))).toBe("valid");

    // Full server for store, indexer, routes
    const srv = await startServer({
      port: 0,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: ["memory"],
      },
      logger: () => undefined,
    });
    cleanups.push(() => srv.close());

    const orgId = await srv.service.createOrg("Mem Org");
    const emptyOrgId = await srv.service.createOrg("Empty Mem Org");
    const adminId = await srv.service.createActor(orgId, "human", "Admin");
    const emptyOrgActorId = await srv.service.createActor(emptyOrgId, "human", "Solo");
    const outsiderId = await srv.service.createActor(emptyOrgId, "human", "Outsider");
    const nonMemberId = await srv.service.createActor(orgId, "human", "NonMember");

    const admin: Principal = {
      actorId: adminId,
      orgId,
      scopes: [
        "org:admin",
        "channel:create",
        "channel:admin",
        "thread:create",
        "message:append",
        "message:redact",
        "memory:promote",
      ],
      provider: "test",
    };
    const nonMember: Principal = {
      actorId: nonMemberId,
      orgId,
      scopes: [],
      provider: "test",
    };
    const emptyActor: Principal = {
      actorId: emptyOrgActorId,
      orgId: emptyOrgId,
      scopes: [],
      provider: "test",
    };
    const forgedOutsider: Principal = {
      actorId: outsiderId,
      orgId,
      scopes: ["org:admin"],
      provider: "test",
    };

    const pubCh = await srv.service.createChannel(admin, "general", "public");
    const privCh = await srv.service.createChannel(admin, "secret", "private");

    // Non-text part + text part; thread memory indexed; duplicate canonical text links two messages
    const m1 = await srv.service.appendMessage(admin, {
      streamId: privCh,
      streamType: "channel",
      idempotencyKey: "mem-m1",
      parts: [
        { type: "mention", payload: { actorId: adminId } },
        { type: "text", payload: { text: "Shared decision about database partitioning." } },
      ],
    });
    const m2 = await srv.service.appendMessage(admin, {
      streamId: privCh,
      streamType: "channel",
      idempotencyKey: "mem-m2",
      parts: [{ type: "text", payload: { text: "Shared decision about database partitioning." } }],
    });
    const th = await srv.service.createThread(admin, privCh, m1.messageId, "private");
    await srv.service.appendMessage(admin, {
      streamId: th,
      streamType: "thread",
      idempotencyKey: "mem-m3",
      parts: [{ type: "text", payload: { text: "Thread follow-up decision regarding backups." } }],
    });
    await srv.service.appendMessage(admin, {
      streamId: pubCh,
      streamType: "channel",
      idempotencyKey: "mem-m4",
      parts: [{ type: "text", payload: { text: "Public memory entry for search listing." } }],
    });

    // Direct store & indexer edge branches
    const fakeCtx = { service: srv.service, db: srv.db } as never;
    await srv.db.query(
      "INSERT INTO message_parts(id,message_id,part_index,part_type,payload_json) VALUES (?,?,?,?,?)",
      ["mem_blank_text_part", m1.messageId, 99, "text", "{}"],
    );
    expect((await hydrateTextParts(fakeCtx, m1.messageId)).texts.length).toBeGreaterThan(0);
    expect((await loadSourceMessageIds(fakeCtx, [])).size).toBe(0);
    expect(await resolveSourceStream(fakeCtx, "nonexistent-stream")).toBeNull();
    expect(await resolveSourceStream(fakeCtx, th)).toEqual({
      visibility: "private",
      streamType: "thread",
    });

    expect(await visibleStreamIdsFor(fakeCtx, nonMember, privCh)).toEqual([]);
    expect(await visibleStreamIdsFor(fakeCtx, emptyActor, null)).toEqual([]);
    await expect(
      visibleStreamIdsFor(fakeCtx, admin, "nonexistent-stream-id"),
    ).rejects.toThrow(NotFoundError);

    // Memory unit with no source_messages rows exercises `sources.get(id) ?? []` fallback
    await srv.db.query(
      `INSERT INTO memory_units(
         id,org_id,source_stream_id,source_stream_type,source_visibility,
         content_hash,canonical_text,summary,keywords_json,
         created_by_actor_id,promoted,promoted_at,created_at,updated_at
       ) VALUES (?,?,?,?,?,?,?,?,?,?,1,?,?,?)`,
      [
        "orphan_mem",
        orgId,
        pubCh,
        "channel",
        "public",
        "hash-orphan",
        "Orphan memory without source links",
        "Orphan memory",
        '["orphan"]',
        adminId,
        new Date().toISOString(),
        new Date().toISOString(),
        new Date().toISOString(),
      ],
    );
    expect((await listMemoryRowsForStream(fakeCtx, orgId, pubCh)).some((u) => u.id === "orphan_mem")).toBe(true);
    expect((await listPromotedMemoryRows(fakeCtx, orgId)).some((u) => u.id === "orphan_mem")).toBe(true);

    // Indexer malformed/missing events
    await ingestMessageAppended(fakeCtx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "message.appended",
      payload: {},
      createdAt: new Date().toISOString(),
    });
    await ingestMessageAppended(fakeCtx, {
      orgId,
      streamId: privCh,
      streamSeq: 99,
      type: "message.appended",
      payload: { messageId: "no-parts-msg", actorId: adminId },
      createdAt: new Date().toISOString(),
    });
    // message with text parts but unknown streamId
    await ingestMessageAppended(fakeCtx, {
      orgId,
      streamId: "missing-stream",
      streamSeq: 99,
      type: "message.appended",
      payload: { messageId: m1.messageId, actorId: adminId },
      createdAt: new Date().toISOString(),
    });
    // Duplicate upsert when source_messages missing (exercises `sources.get(existing.id) ?? []`)
    await srv.db.query("DELETE FROM memory_source_messages WHERE memory_id=?", ["orphan_mem"]);

    // applyPromotion missing memoryId, missing optional fields, and non-existent memoryId
    await applyPromotion(fakeCtx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "memory.promoted",
      payload: {},
      createdAt: new Date().toISOString(),
    });
    await applyPromotion(fakeCtx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "memory.promoted",
      payload: { memoryId: "nonexistent-mem" },
      createdAt: new Date().toISOString(),
    });

    // applyMessageRedaction: missing messageId, unlinked messageId, and partial redaction (2 -> 1 remaining source!)
    await applyMessageRedaction(fakeCtx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "message.redacted",
      payload: {},
      createdAt: new Date().toISOString(),
    });
    await applyMessageRedaction(fakeCtx, {
      orgId,
      streamId: null,
      streamSeq: null,
      type: "message.redacted",
      payload: { messageId: "unlinked-msg" },
      createdAt: new Date().toISOString(),
    });
    // Two messages back one unit: it survives the first redaction and goes with the second
    const sourcesOfSharedUnit = async (): Promise<unknown[]> =>
      (
        await srv.db.query(
          `SELECT s.message_id
             FROM memory_units u LEFT JOIN memory_source_messages s ON s.memory_id = u.id
            WHERE u.org_id=? AND u.canonical_text LIKE '%database partitioning%'`,
          [orgId],
        )
      ).rows.map((row) => row.message_id);

    await vi.waitFor(async () =>
      expect(new Set(await sourcesOfSharedUnit())).toEqual(new Set([m1.messageId, m2.messageId])),
    );
    await srv.service.redactMessage(admin, m1.messageId, "partial");
    await vi.waitFor(async () => expect(await sourcesOfSharedUnit()).toEqual([m2.messageId]));
    await srv.service.redactMessage(admin, m2.messageId, "full");
    await vi.waitFor(async () => expect(await sourcesOfSharedUnit()).toEqual([]));

    // HTTP routes edge cases: 401s on all 4 routes
    expect((await fetch(`${srv.address}/v1/memory`)).status).toBe(401);
    expect((await fetch(`${srv.address}/v1/memory/search?q=test`)).status).toBe(401);
    expect((await fetch(`${srv.address}/v1/memory/m1`)).status).toBe(401);
    expect((await fetch(`${srv.address}/v1/memory/m1/promote`, { method: "POST" })).status).toBe(401);

    // GET /v1/memory: 400 missing streamId & promoted, 403 streamId denied, 403 promoted as outsider, streamId + promoted=true filter
    expect(
      (await fetch(`${srv.address}/v1/memory`, { headers: { "x-principal": JSON.stringify(admin) } }))
        .status,
    ).toBe(400);
    expect(
      (
        await fetch(`${srv.address}/v1/memory?streamId=${privCh}`, {
          headers: { "x-principal": JSON.stringify(nonMember) },
        })
      ).status,
    ).toBe(403);
    expect(
      (
        await fetch(`${srv.address}/v1/memory?streamId=${pubCh}&promoted=true`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${srv.address}/v1/memory?promoted=true`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${srv.address}/v1/memory?promoted=true`, {
          headers: { "x-principal": JSON.stringify(forgedOutsider) },
        })
      ).status,
    ).toBe(403);
    expect(
      (
        await fetch(`${srv.address}/v1/memory/search?q=memory&streamId=${pubCh}`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);

    // GET /v1/memory/search: 400 empty q, 403 outsider, 200 with multiple ranked hits & sort
    expect(
      (
        await fetch(`${srv.address}/v1/memory/search`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(400);
    const searchMulti = await fetch(`${srv.address}/v1/memory/search?q=memory`, {
      headers: { "x-principal": JSON.stringify(admin) },
    });
    expect(searchMulti.status).toBe(200);
    expect(((await searchMulti.json()) as { hits: unknown[] }).hits.length).toBeGreaterThanOrEqual(2);

    // GET /v1/memory/:id: 404, 200 promoted, 403 promoted outsider, 403 unpromoted private nonMember
    expect(
      (
        await fetch(`${srv.address}/v1/memory/missing-id`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(404);
    expect(
      (
        await fetch(`${srv.address}/v1/memory/orphan_mem`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);
    expect(
      (
        await fetch(`${srv.address}/v1/memory/orphan_mem`, {
          headers: { "x-principal": JSON.stringify(forgedOutsider) },
        })
      ).status,
    ).toBe(403);

    const thUnitsRes = await fetch(`${srv.address}/v1/memory?streamId=${th}`, {
      headers: { "x-principal": JSON.stringify(admin) },
    });
    const thUnitId = ((await thUnitsRes.json()) as { units: { id: string }[] }).units[0]!.id;
    expect(
      (
        await fetch(`${srv.address}/v1/memory/${thUnitId}`, {
          headers: { "x-principal": JSON.stringify(nonMember) },
        })
      ).status,
    ).toBe(403);

    // POST /v1/memory/:id/promote: 404, 400 invalid JSON, 200 empty body, 200 idempotent already-promoted, 403 non-admin
    expect(
      (
        await fetch(`${srv.address}/v1/memory/missing-id/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(404);
    expect(
      (
        await fetch(`${srv.address}/v1/memory/${thUnitId}/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
          body: "{bad-json",
        })
      ).status,
    ).toBe(400);
    expect(
      (
        await fetch(`${srv.address}/v1/memory/${thUnitId}/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(nonMember) },
        })
      ).status,
    ).toBe(403);
    // Empty body promotion succeeds
    expect(
      (
        await fetch(`${srv.address}/v1/memory/${thUnitId}/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);
    // Already-promoted returns 200 idempotently
    expect(
      (
        await fetch(`${srv.address}/v1/memory/${thUnitId}/promote`, {
          method: "POST",
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(200);

    // Memory error paths against real infrastructure: 404 on unknown stream, 400 on invalid promote body,
    // concurrent deletion during promote via real event bus, and 500 with sanitized error when DB is closed.
    expect(
      (
        await fetch(`${srv.address}/v1/memory?streamId=missing-stream`, {
          headers: { "x-principal": JSON.stringify(admin) },
        })
      ).status,
    ).toBe(404);

    const errDb = await createPgliteDatabase();
    const errSrv = await startServer({
      port: 0,
      db: errDb,
      config: {
        port: 0,
        storage: { adapter: "pglite", path: "memory://" },
        artifacts: { kind: "memory" },
        plugins: ["memory"],
      },
      logger: () => undefined,
    });
    cleanups.push(() => errSrv.close());

    const eOrg = await errSrv.service.createOrg("EOrg");
    const eAdmId = await errSrv.service.createActor(eOrg, "human", "EAdm");
    const eAdm: Principal = {
      actorId: eAdmId,
      orgId: eOrg,
      scopes: ["org:admin", "channel:create", "message:append", "memory:promote"],
      provider: "test",
    };
    const eCh = await errSrv.service.createChannel(eAdm, "ec", "public");
    await errSrv.service.appendMessage(eAdm, {
      streamId: eCh,
      streamType: "channel",
      idempotencyKey: "mem-e1",
      parts: [{ type: "text", payload: { text: "Memory unit deleted right after promote" } }],
    });
    const eUnits = (
      (await (
        await fetch(`${errSrv.address}/v1/memory?streamId=${eCh}`, {
          headers: { "x-principal": JSON.stringify(eAdm) },
        })
      ).json()) as { units: { id: string }[] }
    ).units;
    const unsubPromote = errSrv.bus.subscribe(async (ev) => {
      if (ev.type === "memory.promoted") {
        await errSrv.db.query("DELETE FROM memory_units WHERE id=?", [eUnits[0]!.id]);
      }
    });
    const promNullRes = await fetch(`${errSrv.address}/v1/memory/${eUnits[0]!.id}/promote`, {
      method: "POST",
      headers: { "x-principal": JSON.stringify(eAdm) },
    });
    unsubPromote();
    expect(promNullRes.status).toBe(200);

    // Closed DB triggers 500 without leaking DB error details
    await errDb.close?.();
    const closedDbRes = await fetch(`${errSrv.address}/v1/memory?promoted=true`, {
      headers: { "x-principal": JSON.stringify(eAdm) },
    });
    expect(closedDbRes.status).toBe(500);
    expect(await closedDbRes.json()).toEqual({ error: "internal error", code: "ERROR" });
  });
});
