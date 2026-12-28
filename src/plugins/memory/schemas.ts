import { createHash } from "node:crypto";
import { Schema } from "effect";
import { READABLE_STREAMS_INDEXES } from "../readable-streams.js";
import type { SearchTable } from "../search/search-index.js";
import { textColumns } from "../search/text.js";

const StreamTypeSchema = Schema.Literals(["channel", "thread"]);
const VisibilitySchema = Schema.Literals(["private", "public"]);

/** The message's `changed_seq` when its text was read, which tells what version a unit is from. */
export const SOURCE_VERSION_SQL =
  "ALTER TABLE IF EXISTS memory_source_messages ADD COLUMN IF NOT EXISTS changed_seq INTEGER";

/**
 * Whether all messages of a memory are still what it was made from. If not, it is about to go, or
 * goes the next time that memory is on.
 *
 * `OFFSET 0` makes Postgres look up the sources of each memory. Without it, a table that has grown
 * since its last `ANALYZE` is read as a whole.
 */
export const isCurrentMemory = (memoryId: string): string =>
  `EXISTS (SELECT 1 FROM memory_source_messages s WHERE s.memory_id = ${memoryId})
   AND NOT EXISTS (
     SELECT 1 FROM memory_source_messages s LEFT JOIN messages m ON m.id = s.message_id
      WHERE s.memory_id = ${memoryId}
        AND (m.id IS NULL OR m.redacted = 1 OR s.changed_seq IS DISTINCT FROM m.changed_seq)
      OFFSET 0)`;

/** The ids of a memory's messages as JSON, in the order they were read. */
export const sourceMessageIds = (memoryId: string): string =>
  `(SELECT jsonb_agg(s.message_id ORDER BY s.created_at, s.message_id)
      FROM (SELECT message_id, MIN(created_at) AS created_at FROM memory_source_messages
             WHERE memory_id = ${memoryId} GROUP BY message_id) s)`;

const { bodyHash, searchText } = textColumns("canonical_text");

export const MEMORY_UNITS: SearchTable = {
  name: "memory_units",
  body: "canonical_text",
  embedded: "TRUE",
  current: isCurrentMemory("d.id"),
};

/**
 * No table refers to `messages`, since the locks that this takes can deadlock with core deleting a
 * channel. Whoever adds memories locks their org first, which deleting an org needs last.
 */
export const MEMORY_SCHEMA = [
  `CREATE TABLE IF NOT EXISTS memory_units (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL,
    source_stream_id TEXT NOT NULL,
    source_stream_type TEXT NOT NULL CHECK (source_stream_type IN ('channel','thread')),
    source_visibility TEXT NOT NULL CHECK (source_visibility IN ('private','public')),
    content_hash TEXT NOT NULL,
    canonical_text TEXT NOT NULL,
    summary TEXT NOT NULL,
    keywords_json TEXT NOT NULL DEFAULT '[]',
    created_by_actor_id TEXT NOT NULL,
    promoted INTEGER NOT NULL DEFAULT 0,
    promoted_at TEXT,
    promoted_by_actor_id TEXT,
    promotion_summary TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE
  )`,
  `CREATE TABLE IF NOT EXISTS memory_source_messages (
    memory_id TEXT NOT NULL,
    org_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (memory_id) REFERENCES memory_units(id) ON DELETE CASCADE
  )`,
  SOURCE_VERSION_SQL,
  // Sources with the same one belong together: the memory was made from all of them at once. The
  // same text can be made more than once, also from the same message.
  `ALTER TABLE memory_source_messages ADD COLUMN IF NOT EXISTS derivation_id TEXT,
                                      DROP CONSTRAINT IF EXISTS memory_source_messages_pkey`,
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_memory_sources
     ON memory_source_messages(memory_id, message_id, derivation_id)`,
  `ALTER TABLE memory_units ADD COLUMN IF NOT EXISTS ${searchText},
                            ADD COLUMN IF NOT EXISTS ${bodyHash},
                            DROP CONSTRAINT IF EXISTS memory_units_org_id_source_stream_id_content_hash_key`,
  // The whole org reads a promoted memory with its sources, so it takes no more of them.
  `CREATE UNIQUE INDEX IF NOT EXISTS idx_memory_units_text ON memory_units(content_hash) WHERE promoted = 0`,
  // The messages that memory knows of, which of them wait to be made into memories, and the
  // `changed_seq` of the others when they were read.
  `CREATE TABLE IF NOT EXISTS memory_messages (
    message_id TEXT PRIMARY KEY,
    stream_id TEXT NOT NULL,
    stream_seq INTEGER NOT NULL,
    waiting BOOLEAN NOT NULL DEFAULT TRUE,
    changed_seq INTEGER,
    claim_id TEXT,
    claimed_until TEXT
  )`,
  `CREATE TABLE IF NOT EXISTS memory_engine (id TEXT PRIMARY KEY)`,
  ...READABLE_STREAMS_INDEXES,
  `CREATE INDEX IF NOT EXISTS idx_memory_messages_waiting ON memory_messages(stream_id, stream_seq) WHERE waiting`,
  `CREATE INDEX IF NOT EXISTS idx_memory_source_derivation ON memory_source_messages(derivation_id)`,
  `CREATE INDEX IF NOT EXISTS idx_memory_units_stream ON memory_units(org_id, source_stream_id, created_at)`,
  `CREATE INDEX IF NOT EXISTS idx_memory_units_promoted ON memory_units(org_id, promoted, promoted_at)`,
  `CREATE INDEX IF NOT EXISTS idx_memory_source_message ON memory_source_messages(message_id)`,
];

const JsonStringsSchema = Schema.String.pipe(Schema.Array, Schema.fromJsonString);

export const MemoryRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  source_stream_id: Schema.String,
  source_stream_type: StreamTypeSchema,
  source_visibility: VisibilitySchema,
  content_hash: Schema.String,
  canonical_text: Schema.String,
  summary: Schema.String,
  keywords_json: JsonStringsSchema,
  source_message_ids: JsonStringsSchema,
  created_by_actor_id: Schema.String,
  promoted: Schema.Finite,
  promoted_at: Schema.NullOr(Schema.String),
  promoted_by_actor_id: Schema.NullOr(Schema.String),
  promotion_summary: Schema.NullOr(Schema.String),
  created_at: Schema.String,
  updated_at: Schema.String,
});

export type MemoryRow = typeof MemoryRowSchema.Type;

export const PromoteBodySchema = Schema.Struct({
  summary: Schema.optional(Schema.String.check(Schema.isMaxLength(500))),
});

export type MemoryUnit = {
  readonly id: string;
  readonly orgId: string;
  readonly sourceStreamId: string;
  readonly sourceStreamType: "channel" | "thread";
  readonly sourceVisibility: "private" | "public";
  readonly canonicalText: string;
  readonly summary: string;
  readonly keywords: string[];
  readonly createdByActorId: string;
  readonly sourceMessageIds: string[];
  readonly promoted: boolean;
  readonly promotedAt: string | null;
  readonly promotedByActorId: string | null;
  readonly promotionSummary: string | null;
  readonly createdAt: string;
  readonly updatedAt: string;
};

export type MemoryIndexEvent =
  | { readonly kind: "upsert"; readonly unit: MemoryUnit }
  | { readonly kind: "delete"; readonly memoryIds: readonly string[] };

export type MemoryIndexProvider = (event: MemoryIndexEvent) => void | Promise<void>;

const providers = new Set<MemoryIndexProvider>();

export const registerMemoryIndexProvider = (provider: MemoryIndexProvider): (() => void) => {
  providers.add(provider);

  return () => {
    providers.delete(provider);
  };
};

export const notifyProviders = async (event: MemoryIndexEvent): Promise<void> => {
  await Promise.allSettled(
    [...providers].map(async (provider) => {
      await provider(event);
    }),
  );
};

const STOPWORDS = new Set([
  "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "from", "has",
  "have", "i", "in", "is", "it", "its", "of", "on", "or", "so", "than", "that",
  "the", "their", "them", "then", "there", "this", "to", "was", "we", "were",
  "with", "you", "your", "our", "us", "if", "do", "does", "did", "not", "no",
  "yes", "ok", "ya", "yeah", "uh", "um", "hmm", "lol",
]);

export const summarize = (canonical: string): string =>
  canonical.length <= 140
    ? canonical
    : // The cut can split an emoji.
      `${canonical.slice(0, 137).replace(/\p{Surrogate}$/u, "")}…`;

export const extractKeywords = (canonical: string): string[] => {
  const seen = new Set<string>();
  const out: string[] = [];

  for (const rawToken of canonical.toLowerCase().split(/[^a-z0-9_-]+/gu)) {
    if (rawToken.length < 3 || STOPWORDS.has(rawToken) || seen.has(rawToken)) {
      continue;
    }

    seen.add(rawToken);
    out.push(rawToken);

    if (out.length >= 16) {
      break;
    }
  }

  return out;
};

export const contentHash = (orgId: string, streamId: string, canonical: string): string =>
  createHash("sha256").update(`${orgId}|${streamId}|${canonical}`).digest("hex");

export const mapRow = (row: MemoryRow): MemoryUnit => ({
  id: row.id,
  orgId: row.org_id,
  sourceStreamId: row.source_stream_id,
  sourceStreamType: row.source_stream_type,
  sourceVisibility: row.source_visibility,
  canonicalText: row.canonical_text,
  summary: row.summary,
  keywords: [...row.keywords_json],
  createdByActorId: row.created_by_actor_id,
  sourceMessageIds: [...row.source_message_ids],
  promoted: row.promoted === 1,
  promotedAt: row.promoted_at,
  promotedByActorId: row.promoted_by_actor_id,
  promotionSummary: row.promotion_summary,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
});

export const clampLimit = (raw: string | undefined): number => {
  const n = Number(raw ?? "20");

  return !Number.isFinite(n) || n <= 0 ? 20 : Math.min(100, Math.floor(n));
};
