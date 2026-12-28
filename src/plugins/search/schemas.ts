import { Schema } from "effect";
import { JsonRecordSchema } from "../../core/schemas.js";
import type { JsonObject } from "../../core/schemas.js";

export type SearchEntityType = "actor" | "channel" | "thread" | "message" | "memory";

export const SEARCH_ENTITY_VALUES = [
  "actor",
  "channel",
  "thread",
  "message",
  "memory",
] as const;

const SearchEntityTypeSchema = Schema.Literals(SEARCH_ENTITY_VALUES);
const ActorTypeSchema = Schema.Literals(["human", "agent", "app"]);
const StreamTypeSchema = Schema.Literals(["channel", "thread"]);
const VisibilitySchema = Schema.Literals(["private", "public"]);

export const SearchQuerySchema = Schema.Struct({
  q: Schema.Trim.check(Schema.isMinLength(1, { message: "is required" })),
  entityTypes: SearchEntityTypeSchema.pipe(Schema.Array, Schema.optional),
  streamId: Schema.optional(Schema.String),
  actorType: Schema.optional(ActorTypeSchema),
  limit: Schema.optional(
    Schema.Int.check(Schema.isGreaterThan(0), Schema.isLessThanOrEqualTo(100)),
  ),
});

export const SuggestQuerySchema = Schema.Struct({
  q: Schema.Trim.check(Schema.isMinLength(1, { message: "is required" })),
  limit: Schema.optional(
    Schema.Int.check(Schema.isGreaterThan(0), Schema.isLessThanOrEqualTo(20)),
  ),
});

const MetadataSchema = Schema.fromJsonString(JsonRecordSchema);
const HighlightsSchema = Schema.String.pipe(Schema.Array, Schema.fromJsonString);

export const SearchDocumentRowSchema = Schema.Struct({
  id: Schema.String,
  entity_type: SearchEntityTypeSchema,
  entity_id: Schema.String,
  source_stream_id: Schema.NullOr(Schema.String),
  source_stream_type: Schema.NullOr(StreamTypeSchema),
  source_visibility: Schema.NullOr(VisibilitySchema),
  promoted: Schema.Finite,
  title: Schema.String,
  snippet: Schema.String,
  highlights: HighlightsSchema,
  actor_type: Schema.NullOr(ActorTypeSchema),
  metadata_json: MetadataSchema,
  updated_at: Schema.String,
});

export type SearchDocumentRow = typeof SearchDocumentRowSchema.Type;

export const SuggestionRowSchema = Schema.Struct({
  entity_type: SearchEntityTypeSchema,
  entity_id: Schema.String,
  title: Schema.String,
  actor_type: Schema.NullOr(ActorTypeSchema),
});

export type SearchHit = {
  readonly documentId: string;
  readonly entityType: SearchEntityType;
  readonly entityId: string;
  readonly score: number;
  readonly title: string;
  readonly snippet: string;
  readonly highlights: string[];
  readonly sourceStreamId: string | null;
  readonly sourceStreamType: "channel" | "thread" | null;
  readonly sourceVisibility: "private" | "public" | null;
  readonly promoted: boolean;
  readonly actorType: "human" | "agent" | "app" | null;
  readonly metadata: JsonObject;
  readonly updatedAt: string;
};

export type SearchSuggestion = {
  readonly entityType: SearchEntityType;
  readonly entityId: string;
  readonly label: string;
  readonly actorType: "human" | "agent" | "app" | null;
};

export const rowToHit = (row: SearchDocumentRow, score: number): SearchHit => ({
  documentId: row.id,
  entityType: row.entity_type,
  entityId: row.entity_id,
  score: Number(score.toFixed(6)),
  title: row.title,
  snippet: row.snippet,
  highlights: [...row.highlights],
  sourceStreamId: row.source_stream_id,
  sourceStreamType: row.source_stream_type,
  sourceVisibility: row.source_visibility,
  promoted: row.promoted === 1,
  actorType: row.actor_type,
  metadata: row.metadata_json,
  updatedAt: row.updated_at,
});

export const parseCsv = (value: string | undefined): string[] | undefined => {
  if (value === undefined || value.length === 0) {
    return undefined;
  }

  return value
    .split(",")
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
};

export const isSearchEntityType = Schema.is(SearchEntityTypeSchema);
