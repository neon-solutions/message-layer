import { randomUUID } from "node:crypto";
import { Schema } from "effect";
import type { DbClient, QueryResultRow, SqlDatabase } from "../../db.js";
import { MESSAGE_TEXT } from "../message-text.js";
import { decodeFirstSqlRow, decodeSqlRows } from "../sql-decode.js";
import type { DerivedMemory, MemoryEngine, MemoryMessage } from "./engine.js";
import { contentHash, extractKeywords, summarize } from "./schemas.js";

/**
 * Longer than `derive` may take. After it, the messages of a server that stopped are free again, and
 * so is a message that failed on its own.
 */
const CLAIM_MS = 10 * 60_000;

const IdRowSchema = Schema.Struct({ id: Schema.String });

const WaitingRowSchema = Schema.Struct({
  id: Schema.String,
  changed_seq: Schema.NullOr(Schema.Finite),
  created_at: Schema.String,
  text: Schema.NullOr(Schema.String),
  actor_id: Schema.String,
  display_name: Schema.String,
  actor_type: Schema.Literals(["human", "agent", "app"]),
});

type WaitingRow = typeof WaitingRowSchema.Type;

const ENGINE_LOCK = "hashtextextended('memory engine', 0)";

/** The changes to the memories of one stream wait for each other, and for `catchUp`, on all servers. */
export const lockStreams = async (tx: DbClient, streamIds: readonly string[]): Promise<void> => {
  await tx.query(
    `SELECT pg_advisory_xact_lock_shared(${ENGINE_LOCK}),
            pg_advisory_xact_lock(hashtextextended('memory of ' || id, 0))
       FROM (SELECT jsonb_array_elements_text(CAST(? AS JSONB)) AS id ORDER BY 1) streams`,
    [JSON.stringify(streamIds)],
  );
};

/**
 * Deleting an org locks it first and its memories last. So whoever changes memories locks their org
 * before them, or the two can deadlock. Returns whether the org is still there.
 */
export const lockOrg = async (tx: DbClient, orgId: string): Promise<boolean> => {
  const { rows } = await tx.query("SELECT id FROM organizations WHERE id = ? FOR KEY SHARE", [orgId]);

  return rows.length > 0;
};

/** Whether the parameter is the engine that started last. Servers with another one stop reading. */
const IS_ACTIVE_ENGINE = "EXISTS (SELECT 1 FROM memory_engine WHERE id = ?)";

const idsOf = (rows: readonly QueryResultRow[], table: string): string[] =>
  decodeSqlRows(IdRowSchema, rows, table).map((row) => row.id);

export const addMessage = async (db: DbClient, messageId: string): Promise<void> => {
  await db.query(
    `INSERT INTO memory_messages(message_id, stream_id, stream_seq)
     SELECT id, stream_id, stream_seq FROM messages WHERE id = ? AND redacted = 0 ON CONFLICT DO NOTHING`,
    [messageId],
  );
};

/** What a change did to memories that were there: which are gone, and which have a source less. */
export type Forgotten = { readonly deleted: readonly string[]; readonly kept: readonly string[] };

/**
 * Takes back what was made from messages that changed. What was made from others together with them
 * goes too, and those are read again. With a `memoryId`, only that memory gives the messages up.
 */
export const forgetMessages = async (
  tx: DbClient,
  messageIds: readonly string[],
  memoryId?: string,
): Promise<Forgotten> => {
  const ids = JSON.stringify(messageIds);
  const ofMemory = memoryId === undefined ? "" : "AND memory_id = ?";

  const sources = await tx.query(
    `WITH changed AS (SELECT jsonb_array_elements_text(CAST(? AS JSONB)) AS id
     ), gone AS (
       DELETE FROM memory_source_messages
        WHERE (message_id IN (SELECT id FROM changed)
               OR derivation_id IN (SELECT derivation_id FROM memory_source_messages
                                     WHERE message_id IN (SELECT id FROM changed))) ${ofMemory}
       RETURNING memory_id, message_id
     ), again AS (
       UPDATE memory_messages q
          SET waiting = (m.redacted = 0), changed_seq = m.changed_seq, claim_id = NULL, claimed_until = NULL
         FROM messages m
        WHERE m.id = q.message_id
          AND q.message_id IN (SELECT id FROM changed UNION SELECT message_id FROM gone)
     )
     SELECT DISTINCT memory_id AS id FROM gone`,
    memoryId === undefined ? [ids] : [ids, memoryId],
  );

  const linked = idsOf(sources.rows, "memory_source_messages");

  const units = await tx.query(
    `DELETE FROM memory_units u
      WHERE u.id IN (SELECT jsonb_array_elements_text(CAST(? AS JSONB)))
        AND NOT EXISTS (SELECT 1 FROM memory_source_messages s WHERE s.memory_id = u.id)
     RETURNING u.id`,
    [JSON.stringify(linked)],
  );

  const deleted = idsOf(units.rows, "memory_units");

  return { deleted, kept: linked.filter((id) => !deleted.includes(id)) };
};

export const forgetMessage = async (
  db: SqlDatabase,
  orgId: string,
  streamId: string,
  messageId: string,
): Promise<Forgotten> =>
  db.tx(async (tx) => {
    await lockStreams(tx, [streamId]);
    await lockOrg(tx, orgId);

    return forgetMessages(tx, [messageId]);
  });

export const forgetStreams = async (
  db: SqlDatabase,
  orgId: string,
  streamIds: readonly string[],
): Promise<readonly string[]> =>
  db.tx(async (tx) => {
    await lockStreams(tx, streamIds);
    await lockOrg(tx, orgId);

    const { rows } = await tx.query(
      `WITH streams AS (SELECT jsonb_array_elements_text(CAST(? AS JSONB)) AS id
       ), read AS (DELETE FROM memory_messages WHERE stream_id IN (SELECT id FROM streams))
       DELETE FROM memory_units
        WHERE org_id = ? AND source_stream_id IN (SELECT id FROM streams) RETURNING id`,
      [JSON.stringify(streamIds), orgId],
    );

    return idsOf(rows, "memory_units");
  });

/**
 * Before 0.5.3 a promoted memory went on to take messages, also ones that differ in case. Leaves it
 * the one that it was made from: with another one, it could keep a redacted spelling.
 */
export const dropLaterSources = async (db: DbClient): Promise<void> => {
  await db.query(
    `DELETE FROM memory_source_messages s USING memory_units u
      WHERE u.id = s.memory_id AND s.derivation_id IS NULL AND s.created_at <> u.created_at`,
  );
};

/** Brings memory up to what happened while it was off. */
export const catchUp = async (db: SqlDatabase, engineId: string): Promise<Forgotten> =>
  db.tx(async (tx) => {
    await tx.query(`SELECT pg_advisory_xact_lock(${ENGINE_LOCK})`);
    await tx.query("SELECT id FROM organizations FOR KEY SHARE");
    await dropLaterSources(tx);
    await tx.query(
      "DELETE FROM memory_messages q WHERE NOT EXISTS (SELECT 1 FROM messages m WHERE m.id = q.message_id)",
    );

    const known = await tx.query("SELECT id FROM memory_engine WHERE id = ?", [engineId]);
    const deleted: string[] = [];

    if (known.rows.length === 0) {
      // People chose the promoted ones, so those stay.
      const { rows } = await tx.query("DELETE FROM memory_units WHERE promoted = 0 RETURNING id");

      deleted.push(...idsOf(rows, "memory_units"));
      await tx.query(
        `UPDATE memory_messages q SET waiting = (m.redacted = 0), claim_id = NULL, claimed_until = NULL
           FROM messages m WHERE m.id = q.message_id`,
      );
      await tx.query("DELETE FROM memory_engine");
      await tx.query("INSERT INTO memory_engine(id) VALUES (?)", [engineId]);
    }

    const orphans = await tx.query(
      `DELETE FROM memory_units u
        WHERE NOT EXISTS (SELECT 1 FROM memory_source_messages s JOIN messages m ON m.id = s.message_id
                           WHERE s.memory_id = u.id)
       RETURNING u.id`,
    );

    deleted.push(...idsOf(orphans.rows, "memory_units"));

    const stale = await tx.query(
      `SELECT s.message_id AS id
         FROM memory_source_messages s LEFT JOIN messages m ON m.id = s.message_id
        WHERE m.id IS NULL OR m.redacted = 1 OR s.changed_seq IS DISTINCT FROM m.changed_seq
       UNION
       SELECT m.id FROM memory_messages q JOIN messages m ON m.id = q.message_id
        WHERE CASE WHEN q.waiting THEN m.redacted = 1
                   ELSE q.changed_seq IS DISTINCT FROM m.changed_seq END`,
    );

    const forgotten = await forgetMessages(tx, idsOf(stale.rows, "memory_source_messages"));

    await tx.query(
      `INSERT INTO memory_messages(message_id, stream_id, stream_seq)
       SELECT m.id, m.stream_id, m.stream_seq FROM messages m
        WHERE m.redacted = 0 AND NOT EXISTS (SELECT 1 FROM memory_messages q WHERE q.message_id = m.id)
       ON CONFLICT DO NOTHING`,
    );

    return { deleted: [...deleted, ...forgotten.deleted], kept: forgotten.kept };
  });

export const listWaitingStreams = async (db: DbClient): Promise<readonly string[]> => {
  const { rows } = await db.query(
    "SELECT DISTINCT stream_id AS id FROM memory_messages WHERE waiting ORDER BY stream_id",
  );

  return idsOf(rows, "memory_messages");
};

export type Batch = {
  /** Only the server that claimed the messages has it. */
  readonly claimId: string;
  readonly streamId: string;
  readonly messages: readonly MemoryMessage[];
  /** All messages of the batch, also those without text, and the version that was read. */
  readonly read: readonly { readonly id: string; readonly changed_seq: number | null }[];
};

const ClaimedRowSchema = Schema.Struct({ until: Schema.String });

/** When the first message that another server claimed is free again, if there is one. */
const waitForClaims = async (tx: DbClient, streamId: string, now: number): Promise<NextBatch> => {
  const { rows } = await tx.query(
    `SELECT claimed_until AS until FROM memory_messages
      WHERE stream_id = ? AND waiting AND claimed_until > ? ORDER BY claimed_until LIMIT 1`,
    [streamId, new Date(now).toISOString()],
  );

  const claimed = decodeFirstSqlRow(ClaimedRowSchema, rows, "memory_messages");

  return claimed === null
    ? { kind: "none" }
    : { kind: "wait", ms: Date.parse(claimed.until) - now };
};

export type NextBatch =
  | { readonly kind: "none" }
  | { readonly kind: "wait"; readonly ms: number }
  | { readonly kind: "batch"; readonly batch: Batch };

/** As many of the first rows as `maxChars` holds, at least one, and whether that is all it holds. */
const takeChars = (rows: readonly WaitingRow[], maxChars: number) => {
  let chars = 0;

  const end = rows.findIndex((row) => {
    chars += row.text?.length ?? 0;

    return chars > maxChars;
  });

  return end === -1
    ? { rows, isFull: chars === maxChars }
    : { rows: rows.slice(0, Math.max(1, end)), isFull: true };
};

const toMessage = (row: WaitingRow): MemoryMessage[] =>
  row.text === null
    ? []
    : [
        {
          id: row.id,
          text: row.text,
          createdAt: row.created_at,
          author: { id: row.actor_id, name: row.display_name, type: row.actor_type },
        },
      ];

/** Takes the next messages of a stream, for this server only, if it is time to read them. */
export const claimBatch = async (
  db: SqlDatabase,
  streamId: string,
  { batch: { idleMs, maxChars, maxMessages }, id: engineId }: Pick<MemoryEngine, "batch" | "id">,
): Promise<NextBatch> =>
  db.tx(async (tx): Promise<NextBatch> => {
    await lockStreams(tx, [streamId]);

    const now = Date.now();

    const result = await tx.query(
      `SELECT m.id, m.changed_seq, m.created_at, left(${MESSAGE_TEXT}, ?) AS text,
              m.actor_id, a.display_name, a.type AS actor_type
         FROM memory_messages q JOIN messages m ON m.id = q.message_id JOIN actors a ON a.id = m.actor_id
        WHERE q.stream_id = ? AND q.waiting AND COALESCE(q.claimed_until, '') <= ? AND m.redacted = 0
          AND ${IS_ACTIVE_ENGINE}
        ORDER BY q.stream_seq LIMIT ?`,
      [maxChars, streamId, new Date(now).toISOString(), engineId, maxMessages],
    );

    const waiting = decodeSqlRows(WaitingRowSchema, result.rows, "memory_messages");

    if (waiting.length === 0) {
      return waitForClaims(tx, streamId, now);
    }

    const { isFull, rows } = takeChars(waiting, maxChars);
    const newest = Math.max(...waiting.map((row) => Date.parse(row.created_at)));
    const readyAt = isFull || waiting.length === maxMessages ? 0 : newest + idleMs;

    if (readyAt > now) {
      return { kind: "wait", ms: readyAt - now };
    }

    const claimId = randomUUID();
    const read = rows.map(({ id, changed_seq }) => ({ id, changed_seq }));

    await tx.query(
      `UPDATE memory_messages SET claim_id = ?, claimed_until = ?
        WHERE message_id IN (SELECT id FROM jsonb_to_recordset(CAST(? AS JSONB)) AS r(id TEXT))`,
      [claimId, new Date(now + CLAIM_MS).toISOString(), JSON.stringify(read)],
    );

    return { kind: "batch", batch: { claimId, streamId, messages: rows.flatMap((row) => toMessage(row)), read } };
  });

export const releaseBatch = async (db: SqlDatabase, batch: Batch): Promise<void> => {
  await db.tx(async (tx) => {
    await lockStreams(tx, [batch.streamId]);
    await tx.query(
      `UPDATE memory_messages SET claim_id = NULL, claimed_until = NULL
        WHERE stream_id = ? AND waiting AND claim_id = ?`,
      [batch.streamId, batch.claimId],
    );
  });
};

const StreamRowSchema = Schema.Struct({
  org_id: Schema.String,
  stream_type: Schema.Literals(["channel", "thread"]),
  visibility: Schema.Literals(["private", "public"]),
});

type StreamRow = typeof StreamRowSchema.Type;

/**
 * Null if a message changed since it was read, or another engine took over. A change after this
 * waits for the lock of the stream before it takes back what is stored, and nothing returns that
 * until then. A lock on the messages could deadlock with core.
 */
const loadStreamOfUnchanged = async (
  tx: DbClient,
  engineId: string,
  batch: Batch,
): Promise<StreamRow | null> => {
  await lockStreams(tx, [batch.streamId]);

  const unchanged = await tx.query(
    `SELECT m.id FROM jsonb_to_recordset(CAST(? AS JSONB)) AS r(id TEXT, changed_seq INTEGER)
       JOIN memory_messages q ON q.message_id = r.id AND q.claim_id = ?
       JOIN messages m ON m.id = r.id AND m.redacted = 0 AND m.changed_seq IS NOT DISTINCT FROM r.changed_seq
      WHERE ${IS_ACTIVE_ENGINE}`,
    [JSON.stringify(batch.read), batch.claimId, engineId],
  );

  if (unchanged.rows.length < batch.read.length) {
    return null;
  }

  const { rows } = await tx.query(
    `SELECT org_id, 'channel' AS stream_type, visibility FROM channels WHERE id = ?
     UNION ALL SELECT org_id, 'thread', visibility FROM threads WHERE id = ?`,
    [batch.streamId, batch.streamId],
  );

  return decodeFirstSqlRow(StreamRowSchema, rows, "channels");
};

const withMessages = (batch: Batch, orgId: string, memories: readonly DerivedMemory[]) => {
  const messages = new Map(batch.messages.map((message) => [message.id, message]));

  return memories.map((memory) => {
    const text = memory.text.replaceAll("\0", " ").toWellFormed().trim();
    const sourceIds = [...new Set(memory.sourceMessageIds)];
    const from = sourceIds.flatMap((id) => messages.get(id) ?? []);
    const newest = from.toSorted((a, b) => a.createdAt.localeCompare(b.createdAt)).at(-1);

    // Without its sources, nothing would find it when one of them is redacted.
    if (newest === undefined || from.length < sourceIds.length) {
      throw new Error("the memory engine returned a memory without source messages of its batch");
    }

    return { text, from, newest, hash: contentHash(orgId, batch.streamId, text), id: randomUUID() };
  });
};

type WithMessages = ReturnType<typeof withMessages>;

const PromotedRowSchema = Schema.Struct({ text: Schema.String, message_id: Schema.String });

/** After a change of the engine, the messages of a promoted memory make the same text again. */
const withoutPromoted = async (
  tx: DbClient,
  orgId: string,
  streamId: string,
  derived: WithMessages,
): Promise<WithMessages> => {
  const { rows } = await tx.query(
    `SELECT u.canonical_text AS text, s.message_id
       FROM memory_units u JOIN memory_source_messages s ON s.memory_id = u.id
      WHERE u.org_id = ? AND u.source_stream_id = ? AND u.promoted = 1
        AND u.canonical_text IN (SELECT jsonb_array_elements_text(CAST(? AS JSONB)))`,
    [orgId, streamId, JSON.stringify(derived.map(({ text }) => text))],
  );

  const promoted = decodeSqlRows(PromotedRowSchema, rows, "memory_units");

  return derived.filter(
    ({ from, text }) =>
      !from.every(({ id }) => promoted.some((row) => row.text === text && row.message_id === id)),
  );
};

const toRows = (batch: Batch, derived: WithMessages) => {
  const versions = new Map(batch.read.map((message) => [message.id, message.changed_seq]));

  const units = derived.map(({ hash, newest, text }) => ({
    id: randomUUID().replaceAll("-", ""),
    content_hash: hash,
    canonical_text: text,
    summary: summarize(text),
    keywords_json: JSON.stringify(extractKeywords(text)),
    created_by_actor_id: newest.author.id,
    created_at: newest.createdAt,
  }));

  const sources = derived.flatMap(({ from, hash, id: derivation }) =>
    from.map(({ author, id }) => ({
      content_hash: hash,
      message_id: id,
      actor_id: author.id,
      changed_seq: versions.get(id) ?? null,
      derivation_id: derivation,
    })),
  );

  // The same text twice is one memory, with the sources of both.
  return { units: [...new Map(units.map((unit) => [unit.content_hash, unit])).values()], sources };
};

/** Returns the ids of the memories, or null if the batch has to be read again. */
export const storeMemories = async (
  db: SqlDatabase,
  engineId: string,
  batch: Batch,
  memories: readonly DerivedMemory[],
): Promise<readonly string[] | null> =>
  db.tx(async (tx) => {
    const stream = await loadStreamOfUnchanged(tx, engineId, batch);

    if (stream === null || !(await lockOrg(tx, stream.org_id))) {
      return null;
    }

    const derived = withMessages(batch, stream.org_id, memories);

    const { sources, units } = toRows(
      batch,
      await withoutPromoted(tx, stream.org_id, batch.streamId, derived),
    );

    const now = new Date().toISOString();

    const { rows } = await tx.query(
      `INSERT INTO memory_units AS u (
         id, org_id, source_stream_id, source_stream_type, source_visibility, content_hash,
         canonical_text, summary, keywords_json, created_by_actor_id, promoted, created_at, updated_at)
       SELECT r.id, ?, ?, ?, ?, r.content_hash, r.canonical_text, r.summary, r.keywords_json,
              r.created_by_actor_id, 0, r.created_at, ?
         FROM jsonb_to_recordset(CAST(? AS JSONB)) AS r(
           id TEXT, content_hash TEXT, canonical_text TEXT, summary TEXT, keywords_json TEXT,
           created_by_actor_id TEXT, created_at TEXT)
       ON CONFLICT (content_hash) WHERE promoted = 0 DO UPDATE SET updated_at = EXCLUDED.updated_at
       RETURNING u.id`,
      [stream.org_id, batch.streamId, stream.stream_type, stream.visibility, now, JSON.stringify(units)],
    );

    await tx.query(
      `INSERT INTO memory_source_messages(
         memory_id, org_id, message_id, actor_id, created_at, changed_seq, derivation_id)
       SELECT u.id, u.org_id, r.message_id, r.actor_id, ?, r.changed_seq, r.derivation_id
         FROM jsonb_to_recordset(CAST(? AS JSONB)) AS r(
           content_hash TEXT, message_id TEXT, actor_id TEXT, changed_seq INTEGER, derivation_id TEXT)
         JOIN memory_units u ON u.content_hash = r.content_hash AND u.promoted = 0`,
      [now, JSON.stringify(sources)],
    );
    await tx.query(
      `UPDATE memory_messages q
          SET waiting = FALSE, changed_seq = r.changed_seq, claim_id = NULL, claimed_until = NULL
         FROM jsonb_to_recordset(CAST(? AS JSONB)) AS r(id TEXT, changed_seq INTEGER)
        WHERE q.message_id = r.id`,
      [JSON.stringify(batch.read)],
    );

    return idsOf(rows, "memory_units");
  });
