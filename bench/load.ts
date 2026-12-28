import { createHash } from "node:crypto";
import type { DbClient, SqlDatabase, SqlValue } from "../src/db.js";
import type { Principal } from "../src/types.js";
import { parseDate } from "./longmemeval.js";
import type { Question } from "./longmemeval.js";

/** The same id on every run, so a database that was loaded before is used again. */
const idOf = (...path: readonly (string | number)[]): string =>
  createHash("sha256").update(path.join("/")).digest("hex").slice(0, 32);

/** A question's history as an org: a public channel per session, a message per turn. */
export type LoadedQuestion = {
  readonly question: Question;
  readonly principal: Principal;
  readonly goldMessages: ReadonlySet<string>;
  readonly goldChannels: ReadonlySet<string>;
};

type Rows = Record<string, SqlValue>[];

const insert = async (db: DbClient, table: string, rows: Rows): Promise<void> => {
  for (let start = 0; start < rows.length; start += 1000) {
    await db.query(
      `INSERT INTO ${table} (${Object.keys(rows[0] ?? {}).join(",")})
       SELECT ${Object.keys(rows[0] ?? {}).join(",")}
         FROM JSONB_POPULATE_RECORDSET(NULL::${table}, CAST(? AS JSONB))`,
      // Postgres text can't hold U+0000.
      [JSON.stringify(rows.slice(start, start + 1000)).replaceAll(String.raw`\u0000`, "")],
    );
  }
};

/**
 * Writes the core tables directly, so a run measures indexing and search rather than tens of
 * thousands of appends. The plugins index what they find when they start.
 */
export const loadQuestion = async (db: SqlDatabase, question: Question): Promise<LoadedQuestion> => {
  const orgId = idOf(question.question_id);
  const actors = { user: idOf(orgId, "user"), assistant: idOf(orgId, "assistant") };
  const createdAt = parseDate(question.haystack_dates[0] ?? "").toISOString();
  const channels: Rows = [];
  const messages: Rows = [];
  const parts: Rows = [];
  const goldMessages = new Set<string>();
  const goldChannels = new Set<string>();

  for (const [index, turns] of question.haystack_sessions.entries()) {
    const channelId = idOf(orgId, index);
    const startedAt = parseDate(question.haystack_dates[index] ?? "").getTime();

    channels.push({
      id: channelId,
      org_id: orgId,
      name: `session-${index + 1}`,
      visibility: "public",
      created_by_actor_id: actors.user,
      created_at: new Date(startedAt).toISOString(),
    });

    if (question.answer_session_ids.includes(question.haystack_session_ids[index] ?? "")) {
      goldChannels.add(channelId);
    }

    for (const [turnIndex, turn] of turns.entries()) {
      const messageId = idOf(channelId, turnIndex);

      messages.push({
        id: messageId,
        org_id: orgId,
        stream_id: channelId,
        stream_type: "channel",
        actor_id: actors[turn.role],
        stream_seq: turnIndex + 1,
        idempotency_key: messageId,
        created_at: new Date(startedAt + turnIndex * 30_000).toISOString(),
        redacted: 0,
      });
      parts.push({
        id: idOf(messageId, "text"),
        message_id: messageId,
        part_index: 0,
        part_type: "text",
        payload_json: JSON.stringify({ text: turn.content }),
      });

      if (turn.has_answer === true) {
        goldMessages.add(messageId);
      }
    }
  }

  const loaded: LoadedQuestion = {
    question,
    goldMessages,
    goldChannels,
    principal: { actorId: actors.user, orgId, scopes: [], provider: "bench" },
  };

  const { rows } = await db.query("SELECT 1 FROM organizations WHERE id = ?", [orgId]);

  if (rows.length > 0) {
    return loaded;
  }

  // At once, since a run takes an org that is there for a complete one.
  await db.tx(async (tx) => {
    await tx.query("INSERT INTO organizations(id,name,created_at) VALUES (?,?,?)", [
      orgId,
      question.question_id,
      createdAt,
    ]);
    await insert(
      tx,
      "actors",
      Object.entries(actors).map(([role, id]) => ({
        id,
        org_id: orgId,
        type: role === "user" ? "human" : "agent",
        display_name: role,
        created_at: createdAt,
      })),
    );
    await insert(tx, "channels", channels);
    await insert(tx, "messages", messages);
    await insert(tx, "message_parts", parts);
  });

  return loaded;
};
