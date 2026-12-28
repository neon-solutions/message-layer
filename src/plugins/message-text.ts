/**
 * `payload_json` without the NULs and halves of a character that JSON can escape and JSONB refuses.
 * `JSON.stringify` escapes no whole character this way. Escaped backslashes are written another way
 * first, so that `\u0000` in the text of a message stays.
 */
const PAYLOAD = String.raw`CAST(regexp_replace(replace(payload_json, '\\', '\u005c'),
  '\\u(0000|d[89a-f][0-9a-f]{2})', ' ', 'g') AS JSONB)`;

/** The text parts of message `m`, NULL if it has none. */
export const MESSAGE_TEXT = `(
  SELECT NULLIF(string_agg(p.payload ->> 'text', E'\\n' ORDER BY p.part_index), '')
    FROM (SELECT part_index, ${PAYLOAD} AS payload
            FROM message_parts WHERE message_id = m.id AND part_type = 'text') p
   WHERE jsonb_typeof(p.payload -> 'text') = 'string')`;
