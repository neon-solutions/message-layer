import type { DbClient, SqlDatabase, SqlValue } from "../../db.js";
import type { Principal } from "../../types.js";
import { SOURCE_COLUMNS_SQL, isCurrentMemory, sourceMessageIds } from "../memory/schemas.js";
import { dropLaterSources } from "../memory/messages.js";
import { MESSAGE_TEXT } from "../message-text.js";
import { READABLE_STREAMS_INDEXES, readableStreams } from "../readable-streams.js";
import type { Condition } from "../readable-streams.js";
import type { SearchTable } from "./search-index.js";
import { textColumns } from "./text.js";

const { bodyHash, searchText } = textColumns("body");

export const SEARCH_SCHEMA = [
  `CREATE TABLE IF NOT EXISTS search_documents (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL,
    entity_type TEXT NOT NULL CHECK (entity_type IN ('actor','channel','thread','message','memory')),
    entity_id TEXT NOT NULL,
    source_stream_id TEXT,
    source_stream_type TEXT CHECK (source_stream_type IS NULL OR source_stream_type IN ('channel','thread')),
    source_visibility TEXT CHECK (source_visibility IS NULL OR source_visibility IN ('private','public')),
    promoted INTEGER NOT NULL DEFAULT 0,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    ${searchText},
    ${bodyHash},
    actor_type TEXT,
    metadata_json TEXT NOT NULL,
    source_changed_seq INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (org_id, entity_type, entity_id),
    FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE
  )`,
  // Search reads it even if memory was last on in a version without it.
  SOURCE_COLUMNS_SQL,
  `CREATE INDEX IF NOT EXISTS idx_search_documents_entity ON search_documents(entity_type, entity_id)`,
  `CREATE INDEX IF NOT EXISTS idx_search_documents_stream ON search_documents(org_id, source_stream_id)`,
  ...READABLE_STREAMS_INDEXES,
  `CREATE INDEX IF NOT EXISTS idx_threads_parent ON threads(parent_message_id)`,
];

const documentId = (type: string, orgId: string, entityId: string): string =>
  `left(encode(sha256(convert_to(${orgId} || '|${type}|' || ${entityId}, 'UTF8')), 'hex'), 32)`;

const upsert = (select: string): string =>
  `INSERT INTO search_documents AS d (
     id, org_id, entity_type, entity_id, source_stream_id, source_stream_type, source_visibility,
     promoted, title, body, actor_type, metadata_json, source_changed_seq, created_at, updated_at
   ) ${select}
   ON CONFLICT (id) DO UPDATE SET
     promoted=EXCLUDED.promoted, title=EXCLUDED.title, body=EXCLUDED.body,
     metadata_json=EXCLUDED.metadata_json, source_changed_seq=EXCLUDED.source_changed_seq,
     updated_at=EXCLUDED.updated_at
   WHERE COALESCE(EXCLUDED.source_changed_seq, 0) >= COALESCE(d.source_changed_seq, 0)
     AND (d.promoted, d.title, d.body, d.metadata_json, d.source_changed_seq)
         IS DISTINCT FROM (EXCLUDED.promoted, EXCLUDED.title, EXCLUDED.body, EXCLUDED.metadata_json,
                           EXCLUDED.source_changed_seq)`;

const cut = (text: string, length: number): string =>
  `CASE WHEN length(${text}) > ${length} THEN left(${text}, ${length - 3}) || '…' ELSE ${text} END`;

export type Scope = { readonly id: string } | "all";

const scoped = (column: string, scope: Scope): { sql: string; params: SqlValue[] } =>
  scope === "all" ? { sql: "TRUE", params: [] } : { sql: `${column} = ?`, params: [scope.id] };

export const indexActors = async (db: DbClient, scope: Scope): Promise<void> => {
  const { sql, params } = scoped("a.id", scope);

  await db.query(
    upsert(
      `SELECT ${documentId("actor", "a.org_id", "a.id")}, a.org_id, 'actor', a.id, NULL, NULL, NULL,
              0, a.display_name, a.display_name || ' (' || a.type || ')', a.type,
              CAST(jsonb_build_object('displayName', a.display_name, 'actorType', a.type,
                                      'createdAt', a.created_at) AS TEXT),
              NULL, a.created_at, a.created_at
         FROM actors a WHERE ${sql}`,
    ),
    params,
  );
};

export const indexChannels = async (db: DbClient, scope: Scope): Promise<void> => {
  const { sql, params } = scoped("c.id", scope);

  await db.query(
    upsert(
      `SELECT ${documentId("channel", "c.org_id", "c.id")}, c.org_id, 'channel', c.id, c.id, 'channel',
              c.visibility, 0, c.name, '#' || c.name, NULL,
              CAST(jsonb_build_object('name', c.name, 'visibility', c.visibility,
                                      'createdAt', c.created_at) AS TEXT),
              NULL, c.created_at, c.created_at
         FROM channels c WHERE ${sql}`,
    ),
    params,
  );
};

/** A thread's title quotes the message it hangs on, so `scope` is that message. */
export const indexThreadsOnMessages = async (db: DbClient, scope: Scope): Promise<void> => {
  const { sql, params } = scoped("t.parent_message_id", scope);

  await db.query(
    upsert(
      `SELECT ${documentId("thread", "t.org_id", "t.id")}, t.org_id, 'thread', t.id, t.id, 'thread',
              t.visibility, 0, t.title, t.title, NULL,
              CAST(jsonb_build_object('channelId', t.channel_id, 'parentMessageId', t.parent_message_id,
                                      'visibility', t.visibility, 'createdAt', t.created_at) AS TEXT),
              t.changed_seq, t.created_at, t.created_at
         FROM (
           SELECT t.*, m.changed_seq,
                  COALESCE('re: ' || left(CASE WHEN m.redacted = 0 THEN ${MESSAGE_TEXT} END, 80),
                           'thread ' || left(t.id, 6)) AS title
             FROM threads t LEFT JOIN messages m ON m.id = t.parent_message_id
            WHERE ${sql} AND NOT EXISTS (
              SELECT 1 FROM search_documents x
               WHERE x.entity_type = 'thread' AND x.entity_id = t.id
                 AND x.source_changed_seq IS NOT DISTINCT FROM m.changed_seq)
         ) t`,
    ),
    params,
  );
};

const isCurrentMessage = `EXISTS (
  SELECT 1 FROM messages m WHERE m.id = d.entity_id AND m.redacted = 0
     AND m.changed_seq IS NOT DISTINCT FROM d.source_changed_seq)`;

/** Message documents whose message is gone, redacted, or has another version by now. */
const deleteStaleMessages = async (db: DbClient, scope: Scope): Promise<void> => {
  const { sql, params } = scoped("d.entity_id", scope);

  await db.query(
    `DELETE FROM search_documents d
      WHERE d.entity_type = 'message' AND ${sql} AND NOT ${isCurrentMessage}`,
    params,
  );
};

/** Replaces the documents of messages that changed, and adds the missing ones. */
const replaceMessages = async (db: DbClient, scope: Scope): Promise<void> => {
  const { sql, params } = scoped("m.id", scope);

  await deleteStaleMessages(db, scope);
  await db.query(
    upsert(
      `SELECT ${documentId("message", "m.org_id", "m.id")}, m.org_id, 'message', m.id, m.stream_id,
              m.stream_type, COALESCE(c.visibility, t.visibility), 0, ${cut("m.body", 80)}, m.body, NULL,
              CAST(jsonb_build_object('messageId', m.id, 'actorId', m.actor_id, 'streamId', m.stream_id,
                                      'streamType', m.stream_type, 'streamSeq', m.stream_seq,
                                      'createdAt', m.created_at) AS TEXT),
              m.changed_seq, m.created_at, m.created_at
         FROM (
           SELECT m.*, ${MESSAGE_TEXT} AS body FROM messages m
            WHERE m.redacted = 0 AND ${sql} AND NOT EXISTS (
              SELECT 1 FROM search_documents x WHERE x.entity_type = 'message' AND x.entity_id = m.id)
           -- Otherwise Postgres reads the text of every message, also of those with a document.
           OFFSET 0
         ) m
         LEFT JOIN channels c ON m.stream_type = 'channel' AND c.id = m.stream_id
         LEFT JOIN threads t ON m.stream_type = 'thread' AND t.id = m.stream_id
        WHERE m.body IS NOT NULL`,
    ),
    params,
  );
};

export const indexMessages = async (db: SqlDatabase, scope: Scope): Promise<void> => {
  if (scope === "all") {
    await replaceMessages(db, scope);

    return;
  }

  await db.tx(async (tx) => {
    // On its own, so that the next statements see what an edit that held the row has written.
    await tx.query("SELECT 1 FROM messages WHERE id = ? FOR SHARE", [scope.id]);
    await replaceMessages(tx, scope);
  });
};

const hasMemoryTables = async (db: DbClient): Promise<boolean> => {
  const { rows } = await db.query("SELECT 1 WHERE to_regclass('memory_units') IS NOT NULL");

  return rows.length > 0;
};

export const searchDocuments = async (db: DbClient): Promise<SearchTable> => ({
  name: "search_documents",
  body: "body",
  embedded: "entity_type IN ('message','memory')",
  named: "entity_type IN ('actor','channel')",
  // An update may be late, or have failed.
  current: `CASE d.entity_type
     WHEN 'message' THEN ${isCurrentMessage}
     WHEN 'thread' THEN EXISTS (
       SELECT 1 FROM threads t LEFT JOIN messages m ON m.id = t.parent_message_id
        WHERE t.id = d.entity_id AND m.changed_seq IS NOT DISTINCT FROM d.source_changed_seq)
     WHEN 'memory' THEN ${(await hasMemoryTables(db)) ? isCurrentMemory("d.entity_id") : "FALSE"}
     ELSE TRUE END`,
});

const deleteStaleMemories = async (db: DbClient, scope: Scope): Promise<void> => {
  const { sql, params } = scoped("d.entity_id", scope);

  await db.query(
    `DELETE FROM search_documents d
      WHERE d.entity_type = 'memory' AND ${sql} AND NOT (${isCurrentMemory("d.entity_id")})`,
    params,
  );
};

export const deleteMemories = async (db: DbClient, memoryIds: readonly string[]): Promise<void> => {
  await db.query(
    `DELETE FROM search_documents
      WHERE entity_type = 'memory' AND entity_id IN (SELECT jsonb_array_elements_text(CAST(? AS JSONB)))`,
    [JSON.stringify(memoryIds)],
  );
};

/** Also when memory is off, or handles the same event later. */
export const deleteMemoriesOfMessage = async (db: DbClient, messageId: string): Promise<void> => {
  if (await hasMemoryTables(db)) {
    await db.query(
      `DELETE FROM search_documents d
        WHERE d.entity_type = 'memory' AND d.entity_id IN (
          SELECT s.memory_id FROM memory_source_messages s WHERE s.message_id = ?)
          AND NOT (${isCurrentMemory("d.entity_id")})`,
      [messageId],
    );
  }
};

export const indexMemories = async (db: DbClient, scope: Scope): Promise<void> => {
  if (!(await hasMemoryTables(db))) {
    return;
  }

  const { sql, params } = scoped("u.id", scope);

  await deleteStaleMemories(db, scope);
  await db.query(
    upsert(
      `SELECT ${documentId("memory", "u.org_id", "u.id")}, u.org_id, 'memory', u.id, u.source_stream_id,
              u.source_stream_type, u.source_visibility, u.promoted, u.summary, u.canonical_text, NULL,
              CAST(jsonb_build_object(
                'memoryId', u.id, 'keywords', CAST(u.keywords_json AS JSONB),
                'sourceMessageIds', ${sourceMessageIds("u.id")},
                'promoted', u.promoted = 1, 'promotionSummary', u.promotion_summary,
                'createdAt', u.created_at) AS TEXT),
              NULL, u.created_at, u.updated_at
         FROM memory_units u WHERE ${sql} AND ${isCurrentMemory("u.id")}`,
    ),
    params,
  );
};

export const deleteDocumentsOfStreams = async (
  db: DbClient,
  orgId: string,
  streamIds: readonly string[],
): Promise<void> => {
  await db.query(
    `DELETE FROM search_documents
      WHERE org_id = ? AND source_stream_id IN (SELECT jsonb_array_elements_text(CAST(? AS JSONB)))`,
    [orgId, JSON.stringify(streamIds)],
  );
};

/** Brings the documents up to what happened while search was off. */
export const indexEverything = async (db: SqlDatabase): Promise<void> => {
  await db.query(
    `DELETE FROM search_documents d
      WHERE (d.source_stream_type = 'channel' AND NOT EXISTS (SELECT 1 FROM channels c WHERE c.id = d.source_stream_id))
         OR (d.source_stream_type = 'thread' AND NOT EXISTS (SELECT 1 FROM threads t WHERE t.id = d.source_stream_id))`,
  );
  await indexActors(db, "all");
  await indexChannels(db, "all");
  await indexMessages(db, "all");
  await indexThreadsOnMessages(db, "all");

  if (await hasMemoryTables(db)) {
    await dropLaterSources(db);
    await indexMemories(db, "all");
  }
};

export type DocumentFilter = {
  readonly entityTypes?: readonly string[];
  readonly streamId?: string;
  readonly actorType?: string;
};

const oneOf = (values: readonly string[]): string => values.map(() => "?").join(",");

export const readableBy = (principal: Principal, filter: DocumentFilter): Condition => {
  const streams = readableStreams(principal);

  const clauses = [
    "d.org_id = ?",
    `(d.entity_type = 'actor' OR (d.entity_type = 'memory' AND d.promoted = 1)
      OR d.source_stream_id IN (${streams.sql}))`,
  ];

  const params: SqlValue[] = [principal.orgId, ...streams.params];

  if (filter.entityTypes !== undefined && filter.entityTypes.length > 0) {
    clauses.push(`d.entity_type IN (${oneOf(filter.entityTypes)})`);
    params.push(...filter.entityTypes);
  }

  if (filter.streamId !== undefined) {
    clauses.push("d.source_stream_id = ?");
    params.push(filter.streamId);
  }

  if (filter.actorType !== undefined) {
    clauses.push("(d.entity_type <> 'actor' OR d.actor_type = ?)");
    params.push(filter.actorType);
  }

  return { sql: clauses.join(" AND "), params };
};
