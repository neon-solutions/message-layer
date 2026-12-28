import { Predicate, Schema } from "effect";
import { splitCommand } from "./core/messages-parts.js";
import type { JsonObject } from "./core/schemas.js";
import { parseJsonRecord } from "./core/utils.js";
import type { DbClient, SqlDatabase } from "./db.js";

const PAGE_PARTS = 500;
const PAGE_BYTES = 16 * 1024 * 1024;
const PROGRAM_LIMIT_EXCEEDED = "54000";

const PartRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  message_id: Schema.String,
  part_index: Schema.Finite,
  part_type: Schema.Literals(["mention", "command"]),
  payload_json: Schema.String,
});

const InvocationRowSchema = Schema.Struct({
  message_id: Schema.String,
  payload_json: Schema.String,
});

type PartRow = typeof PartRowSchema.Type;

type Target = {
  readonly partId: string;
  readonly orgId: string;
  readonly actorId: string | null;
  readonly commandId: string | null;
  readonly commandName: string | null;
};

type Invocation = Pick<Target, "actorId" | "commandId">;

const decodePartRows = Schema.decodeUnknownPromise(Schema.Array(PartRowSchema));
const decodeInvocationRows = Schema.decodeUnknownPromise(Schema.Array(InvocationRowSchema));

/** Postgres stores no text with a NUL. Nothing can be looked up by one either. */
const orNull = (value: string): string | null =>
  value.length > 0 && !value.includes("\0") ? value : null;

const textOf = (payload: JsonObject, key: string): string => {
  const value = payload[key];

  return Predicate.isString(value) ? value : "";
};

const placeholders = (values: readonly unknown[]): string => values.map(() => "?").join(",");

const invocationKey = (messageId: string, partIndex: number): string =>
  `${messageId}:${partIndex}`;

/** What the `command.invoked` events of the messages say, by message and part. */
const readInvocations = async (
  db: DbClient,
  messageIds: readonly string[],
): Promise<ReadonlyMap<string, Invocation>> => {
  if (messageIds.length === 0) {
    return new Map();
  }

  const { rows } = await db.query(
    `SELECT m.id AS message_id, e.payload_json
       FROM messages m
       JOIN events e ON e.org_id = m.org_id AND e.stream_id = m.stream_id
        AND e.stream_seq = m.stream_seq AND e.event_type = 'command.invoked'
      WHERE m.id IN (${placeholders(messageIds)})`,
    messageIds,
  );

  const invocations = await decodeInvocationRows(rows);

  return new Map(
    invocations.flatMap((row) => {
      const payload = parseJsonRecord(row.payload_json);
      const { partIndex } = payload;

      const invocation = {
        actorId: orNull(textOf(payload, "ownerActorId")),
        commandId: orNull(textOf(payload, "commandId")),
      };

      return Predicate.isNumber(partIndex)
        ? [[invocationKey(row.message_id, partIndex), invocation] as const]
        : [];
    }),
  );
};

const targetOf = (row: PartRow, invocations: ReadonlyMap<string, Invocation>): Target => {
  const payload = parseJsonRecord(row.payload_json);
  const part = { partId: row.id, orgId: row.org_id };

  if (row.part_type === "mention") {
    const actorId = orNull(textOf(payload, "actorId").trim());

    return { ...part, actorId, commandId: null, commandName: null };
  }

  const invocation = invocations.get(invocationKey(row.message_id, row.part_index));

  return {
    ...part,
    actorId: invocation?.actorId ?? null,
    commandId: invocation?.commandId ?? null,
    commandName: orNull(splitCommand(textOf(payload, "command").trim()).commandName),
  };
};

const writeTargets = async (db: SqlDatabase, targets: readonly Target[]): Promise<void> =>
  db.tx(async (tx) => {
    const orgIds = [...new Set(targets.map(({ orgId }) => orgId))];

    // The insert has to see what was committed while it waited for the lock.
    await tx.query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED");

    // A redaction or a deletion holds its org. After it, the join below doesn't find the part.
    await tx.query(
      `SELECT id FROM organizations WHERE id IN (${placeholders(orgIds)}) ORDER BY id FOR NO KEY UPDATE`,
      orgIds,
    );

    await tx.query(
      `INSERT INTO message_targets(id,org_id,message_id,stream_id,part_index,target_kind,target_actor_id,command_id,command_name)
       SELECT mp.id || ':' || mp.part_type, m.org_id, mp.message_id, m.stream_id, mp.part_index, mp.part_type,
              v.actor_id, v.command_id, v.command_name
         FROM (VALUES ${targets.map(() => "(?,?,?,?)").join(",")}) AS v(part_id, actor_id, command_id, command_name)
         JOIN message_parts mp ON mp.id = v.part_id
         JOIN messages m ON m.id = mp.message_id
       ON CONFLICT DO NOTHING`,
      targets.flatMap(({ partId, actorId, commandId, commandName }) => [
        partId,
        actorId,
        commandId,
        commandName,
      ]),
    );
  });

/** Leaves a name empty when it is too long for an index entry, and only then. */
const insertTargets = async (db: SqlDatabase, targets: readonly Target[]): Promise<void> => {
  try {
    await writeTargets(db, targets);
  } catch (error) {
    if (!Predicate.hasProperty(error, "code") || error.code !== PROGRAM_LIMIT_EXCEEDED) {
      throw error;
    }

    if (targets.length === 1) {
      await writeTargets(
        db,
        targets.map((target) => ({ ...target, actorId: null, commandName: null })),
      );

      return;
    }

    const middle = Math.ceil(targets.length / 2);

    await insertTargets(db, targets.slice(0, middle));
    await insertTargets(db, targets.slice(middle));
  }
};

type Cursor = { readonly messageId: string; readonly partIndex: number };

/** Returns where the next page starts, or null after the last one. */
const backfillPage = async (db: SqlDatabase, after: Cursor): Promise<Cursor | null> => {
  // Without a bound of its own, each join would read its table from the start for every page.
  const { rows } = await db.query(
    `SELECT id, org_id, message_id, part_index, part_type, payload_json
       FROM (
         SELECT part.*,
                ROW_NUMBER() OVER (ORDER BY message_id, part_index) AS position,
                SUM(OCTET_LENGTH(payload_json)) OVER (ORDER BY message_id, part_index) AS page_bytes
           FROM (
             SELECT mp.id, m.org_id, mp.message_id, mp.part_index, mp.part_type, mp.payload_json
               FROM message_parts mp
               JOIN messages m ON m.id = mp.message_id AND m.id >= ?
              WHERE (mp.message_id, mp.part_index) > (?, ?) AND mp.part_type IN ('mention', 'command')
                AND NOT EXISTS (
                  SELECT 1 FROM message_targets t
                   WHERE t.message_id = mp.message_id AND t.message_id >= ?
                     AND t.part_index = mp.part_index AND t.target_kind = mp.part_type)
              ORDER BY mp.message_id, mp.part_index
              LIMIT ${PAGE_PARTS}
           ) part
       ) page
      WHERE position = 1 OR page_bytes <= ${PAGE_BYTES}
      ORDER BY message_id, part_index`,
    [after.messageId, after.messageId, after.partIndex, after.messageId],
  );

  const page = await decodePartRows(rows);
  const last = page.at(-1);

  if (last === undefined) {
    return null;
  }

  const invocations = await readInvocations(db, [
    ...new Set(page.flatMap((row) => (row.part_type === "command" ? [row.message_id] : []))),
  ]);

  await insertTargets(
    db,
    page.map((row) => targetOf(row, invocations)),
  );

  return { messageId: last.message_id, partIndex: last.part_index };
};

/** A call stays in memory until the last page is done, so it holds a cursor and no rows. */
const backfillPages = async (db: SqlDatabase, after: Cursor): Promise<void> => {
  const next = await backfillPage(db, after);

  if (next !== null) {
    await backfillPages(db, next);
  }
};

/**
 * Adds the targets of messages that a version without `message_targets` stored. It reads the
 * payloads here because jsonb refuses some of the JSON a message may hold, and a start that fails
 * on a stored message fails every time. A part that names nothing gets an empty target, so that
 * the next start doesn't read it again.
 */
export const backfillMessageTargets = async (db: SqlDatabase): Promise<void> => {
  // Nothing is missing at a normal start, and to count that takes one scan without any order.
  const { rows } = await db.query(
    `SELECT COUNT(*) > 0 AS missing
       FROM message_parts mp
      WHERE mp.part_type IN ('mention', 'command')
        AND NOT EXISTS (
          SELECT 1 FROM message_targets t
           WHERE t.message_id = mp.message_id AND t.part_index = mp.part_index
             AND t.target_kind = mp.part_type)`,
  );

  if (rows.at(0)?.missing !== false) {
    await backfillPages(db, { messageId: "", partIndex: -1 });
  }
};
