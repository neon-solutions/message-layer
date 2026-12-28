import { Schema } from "effect";
import { MessagePartTypeSchema } from "./schemas.js";
import type { MessageRecordPart } from "./types.js";
import { parseJsonRecord } from "./utils.js";

/**
 * Selects the parts together with their message `m`. Two queries could see an edit in between, and
 * pair the message's old state with its new parts.
 */
export const PARTS_JSON_SQL = `(SELECT json_agg(json_build_object(
    'index', p.part_index, 'type', p.part_type, 'payload', p.payload_json
  ) ORDER BY p.part_index)::text FROM message_parts p WHERE p.message_id = m.id) AS parts_json`;

const PartJsonSchema = Schema.Struct({
  index: Schema.Finite,
  type: MessagePartTypeSchema,
  payload: Schema.String,
});

export const PartsJsonSchema = PartJsonSchema.pipe(
  Schema.Array,
  Schema.fromJsonString,
  Schema.NullOr,
);

export const toRecordParts = (parts: typeof PartsJsonSchema.Type): MessageRecordPart[] =>
  (parts ?? []).map(({ index, type, payload }) => ({
    index,
    type,
    payload: parseJsonRecord(payload),
  }));
