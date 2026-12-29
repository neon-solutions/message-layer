/**
 * This oracle owns the promise that the server starts on every message it has accepted, and that a
 * start restores the targets of messages that a version without `message_targets` stored.
 *
 * ```ts
 * append(general, [{ type: "mention", payload: { actorId: bot, label } }]);
 * db.query("DELETE FROM message_targets"); // what an older version leaves
 * await createPostgresDatabaseFromPool(pool); // resolves, and the mention's target is back
 * ```
 *
 * Why does it matter that a start doesn't fail on a message? The next start reads the same message.
 *
 * A target says which actor a mention or a command points at, and `queryMessages` finds messages
 * by it. An append writes the targets next to the parts. A start fills in the ones that are
 * missing from the stored payloads, which are JSON text of the caller's choice.
 *
 * The law: after a start, the targets of every accepted message are the ones its parts name,
 * whether or not they were there before. When it breaks, the server doesn't start, or a search by
 * actor or command misses old messages.
 *
 * The histories build each part from the actor, the command and the owner it means, and wrap them in
 * whitespace and unusual text, so the model knows the targets without parsing anything. Not here:
 * what an append refuses and concurrent starts.
 */
import type { Observation, Verdict } from "@tanstack/oracles";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Arbitrary } from "fast-check";
import { array, boolean, constant, constantFrom, oneof, record } from "fast-check";
import { Pool } from "pg";
import { afterAll } from "vitest";
import { createPostgresDatabaseFromPool } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { MessageLayer, ValidationError } from "../../src/service.js";
import type { MessagePart, Principal } from "../../src/types.js";
import { startLocalPostgresServer } from "../helpers/pg-wire-pglite.js";

const LAW = "ml-start-restores-targets";

/** Text that JSON can hold. */
const ODD_TEXTS = ["\u0000", "\uD800", "a\uDFFF\u0000", "\\u0000", "two\nlines", "\uFEFF\u{1F600}"] as const;
const PADDING = ["", " ", "\t\n", "\u00A0", "\u000B\u2003"] as const;

type OddText = (typeof ODD_TEXTS)[number];
type Padding = (typeof PADDING)[number];

type Part =
  | { readonly kind: "text"; readonly odd: OddText }
  | { readonly kind: "mention"; readonly padding: Padding; readonly odd: OddText }
  | {
      readonly kind: "command";
      /** `deploy` is registered by the bot, `status` by nobody. */
      readonly name: "deploy" | "status";
      readonly owner: "bot" | "nobody" | null;
      readonly padding: Padding;
      readonly odd: OddText;
    };

type History = {
  readonly messages: readonly (readonly Part[])[];
  /** Edit or redact the first message before startup. */
  readonly edit?: readonly Part[];
  readonly redact?: boolean;
  readonly replaceCommand?: boolean;
  /** The targets that are gone when the server starts. */
  readonly lost: "all" | "of the first part" | "none";
};

const oddArb = constantFrom<OddText[]>(...ODD_TEXTS);
const paddingArb = constantFrom<Padding[]>(...PADDING);

const partArb: Arbitrary<Part> = oneof(
  record({ kind: constant("text" as const), odd: oddArb }),
  record({ kind: constant("mention" as const), padding: paddingArb, odd: oddArb }),
  record({
    kind: constant("command" as const),
    name: constantFrom<("deploy" | "status")[]>("deploy", "status"),
    owner: constantFrom<("bot" | "nobody" | null)[]>("bot", "nobody", null),
    padding: paddingArb,
    odd: oddArb,
  }),
);

const historyArb: Arbitrary<History> = record({
  messages: array(array(partArb, { minLength: 1, maxLength: 502 }), { minLength: 1, maxLength: 4 }),
  edit: array(partArb, { minLength: 1, maxLength: 4 }),
  redact: boolean(),
  replaceCommand: boolean(),
  lost: constantFrom<History["lost"][]>("all", "all", "of the first part", "none"),
}, { requiredKeys: ["messages", "lost"] });

const targetOf = (part: Part): string | null => {
  if (part.kind === "text") {
    return null;
  }

  if (part.kind === "mention") {
    return "mention of the bot";
  }

  return part.name === "deploy" && part.owner !== "nobody"
    ? "deploy of the bot"
    : `unregistered ${part.name}`;
};

const targetsOf = (messages: History["messages"]): string[] =>
  messages.flatMap((parts, message) =>
    parts.flatMap((part, index) => {
      const target = targetOf(part);

      return target === null ? [] : [`${message}.${index}: ${target}`];
    }),
  ).toSorted();

const model = ({ messages, edit, redact }: History) => {
  const first = messages[0]!;
  const refused = [...first, ...(edit ?? [])].some((part) => part.kind === "command");
  const current = redact ? [] : refused ? first : edit ?? first;
  const remaining = [current, ...messages.slice(1)];

  return {
    appended: targetsOf(messages),
    edit: edit === undefined ? "none" : refused ? "invalid" : "accepted",
    stored: targetsOf(remaining),
    targeted: remaining.flatMap((parts, index) =>
      parts.some((part) => part.kind === "mention" || targetOf(part) === "deploy of the bot")
        ? [index]
        : [],
    ),
  };
};

const check = (
  _history: History,
  trace: readonly Observation[],
  targets: ReturnType<typeof model>,
): Verdict => {
  const expected: readonly (readonly [string, unknown])[] = [
    ["appended", "accepted"],
    ["targets after the append", targets.appended],
    ["edit", targets.edit],
    ["targets before loss", targets.stored],
    ["start", "started"],
    ["targets after the start", targets.stored],
    ["messages targeting the original bot", targets.targeted],
    ["ids of the targets that were there", "kept"],
  ];

  for (const [checkpoint, value] of expected) {
    const seen = trace.find((observation) => observation.checkpoint === checkpoint);
    const difference = differs(checkpoint, LAW, seen?.value, value);

    if (difference !== undefined) {
      return difference;
    }
  }

  return pass;
};

const reached = ({ messages, lost, edit, redact, replaceCommand }: History): Set<string> => {
  const first = messages[0]!;
  const editable = ![...first, ...(edit ?? [])].some(({ kind }) => kind === "command");
  const current = redact ? [] : editable ? edit ?? first : first;
  const parts = [...current, ...messages.slice(1).flat()];
  const states = new Set<string>();
  const allLost = lost === "all";
  const refusedByJsonb = (odd: OddText) => /[\0\p{Cs}]/u.test(odd);

  if (allLost && current.filter(({ kind }) => kind !== "text").length > 500) {
    states.add("one message spans two backfill pages");
  }

  if (allLost && edit && editable && !redact && current.some(({ kind }) => kind === "mention")) {
    states.add("edited mentions at startup");
  }

  if (redact && first.some(({ kind }) => kind !== "text")) {
    states.add("redacted target at startup");
  }

  if (allLost && replaceCommand && parts.some((part) => targetOf(part) === "deploy of the bot")) {
    states.add("lost invocation after command ownership changed");
  }

  if (allLost && parts.some((part) => part.kind === "mention" && refusedByJsonb(part.odd))) {
    states.add("lost mention with text that jsonb refuses");
  }

  if (allLost && parts.some((part) => part.kind === "command" && refusedByJsonb(part.odd))) {
    states.add("lost command with text that jsonb refuses");
  }

  if (lost === "none" && parts.some((part) => part.kind !== "text" && refusedByJsonb(part.odd))) {
    states.add("start on text that jsonb refuses");
  }

  if (allLost && parts.some((part) => part.kind !== "text" && /[^ \t\n\r]/u.test(part.padding))) {
    states.add("lost target in unusual whitespace");
  }

  if (allLost && [current, ...messages.slice(1)].some((message) => message.filter(({ kind }) => kind === "command").length > 1)) {
    states.add("lost commands of one message");
  }

  if (
    lost === "of the first part" &&
    [current, ...messages.slice(1)].some(([first, ...rest]) => first?.kind !== "text" && rest.some(({ kind }) => kind !== "text"))
  ) {
    states.add("message that lost one of its targets");
  }

  return states;
};

let server: ReturnType<typeof startLocalPostgresServer> | undefined;
let pool: Pool | undefined;

afterAll(async () => {
  await pool?.end();
  await (await server)?.close();
});

const start = async () => {
  server ??= startLocalPostgresServer();
  pool ??= new Pool({ connectionString: (await server).connectionString, max: 1 });

  return createPostgresDatabaseFromPool(pool);
};

const toMessagePart = (part: Part, bot: string): MessagePart => {
  if (part.kind === "text") {
    return { type: "text", payload: { text: part.odd } };
  }

  if (part.kind === "mention") {
    const actorId = `${part.padding}${bot}${part.padding}`;

    return { type: "mention", payload: { actorId, label: part.odd } };
  }

  const owner = part.owner === null ? "" : `${part.owner}${part.padding}:${part.padding}`;
  const command = `${part.padding}${owner}${part.name}${part.padding}`;

  return { type: "command", payload: { command, args: { [part.odd]: part.odd } } };
};

const drive = async (
  history: History,
  observe: (checkpoint: string, value: unknown) => void,
): Promise<void> => {
  const db = await start();
  const service = new MessageLayer(db, { bus: new InProcessEventBus() });
  const orgId = await service.createOrg("Start");

  const principal = async (name: string, scopes: string[]): Promise<Principal> => ({
    actorId: await service.createActor(orgId, "app", name),
    orgId,
    scopes,
    provider: "oracle",
  });

  const admin = await principal("admin", [
    "channel:create",
    "grant:create",
    "message:append",
    "command:invoke",
  ]);

  const bot = await principal("bot", []);
  const channel = await service.createChannel(admin, "general", "public");
  const { commandId, requestId } = await service.registerCommand(bot, { name: "deploy" });

  await service.resolvePermissionRequest(admin, requestId, true);

  const messageIds: string[] = [];

  const targetIds = async (): Promise<string[]> => {
    const { rows } = await db.query("SELECT id FROM message_targets WHERE org_id=?", [orgId]);

    return rows.map(({ id }) => String(id));
  };

  const targets = async (): Promise<string[]> => {
    const { rows } = await db.query(
      "SELECT * FROM message_targets WHERE org_id=? ORDER BY part_index",
      [orgId],
    );

    return rows
      .map((row) => {
        const ofBot = row.target_actor_id === bot.actorId;
        const unregistered = row.target_actor_id === null && row.command_id === null;
        const stream = row.stream_id === channel ? "" : "another stream, ";
        const place = `${stream}${messageIds.indexOf(String(row.message_id))}.${String(row.part_index)}`;

        if (row.target_kind === "mention") {
          return `${place}: ${ofBot ? "mention of the bot" : "mention of someone else"}`;
        }

        return ofBot && row.command_id === commandId
          ? `${place}: ${String(row.command_name)} of the bot`
          : `${place}: ${unregistered ? "unregistered" : "misattributed"} ${String(row.command_name)}`;
      })
      .toSorted();
  };

  try {
    for (const [index, parts] of history.messages.entries()) {
      const appended = await service.appendMessage(admin, {
        streamId: channel,
        streamType: "channel",
        parts: parts.map((part) => toMessagePart(part, bot.actorId)),
        idempotencyKey: String(index),
      });

      if (!("messageId" in appended)) {
        throw new Error("the append was denied");
      }

      messageIds.push(appended.messageId);
    }

    observe("appended", "accepted");
    observe("targets after the append", await targets());

    const first = messageIds[0]!;

    if (history.edit === undefined) {
      observe("edit", "none");
    } else {
      const parts = history.edit.map((part) => toMessagePart(part, bot.actorId));

      observe("edit", await service.editMessage(admin, first, parts).then(
        () => "accepted",
        (error: unknown) => error instanceof ValidationError ? "invalid" : String(error),
      ));
    }

    if (history.redact) {
      await service.redactMessage(admin, first);
    }

    if (history.replaceCommand) {
      await service.deleteCommand(bot, commandId);
      const replacement = await service.registerCommand(admin, { name: "deploy" });
      await service.resolvePermissionRequest(admin, replacement.requestId, true);
    }

    observe("targets before loss", await targets());

    if (history.lost !== "none") {
      await db.query(
        `DELETE FROM message_targets WHERE org_id=? ${history.lost === "all" ? "" : "AND part_index=0"}`,
        [orgId],
      );
    }

    const present = await targetIds();

    observe(
      "start",
      await start().then(
        () => "started",
        (error: unknown) => `failed: ${String(error)}`,
      ),
    );
    observe("targets after the start", await targets());
    const queried = await service.queryMessages(bot, { targetActorId: bot.actorId, includeRedacted: true });

    observe("messages targeting the original bot", queried.messages.map(({ id }) => messageIds.indexOf(id)));

    const restored = new Set(await targetIds());

    observe(
      "ids of the targets that were there",
      present.every((id) => restored.has(id)) ? "kept" : "changed",
    );
  } finally {
    await service.dispose();
    // The next history starts on the same database.
    await db.query(
      "DELETE FROM message_parts WHERE message_id IN (SELECT id FROM messages WHERE org_id=?)",
      [orgId],
    );
  }
};

const mention = (odd: OddText, padding: Padding = ""): Part => ({ kind: "mention", padding, odd });

const command = (
  name: "deploy" | "status",
  odd: OddText,
  { owner = null, padding = "" }: { owner?: "bot" | "nobody" | null; padding?: Padding } = {},
): Part => ({ kind: "command", name, owner, padding, odd });

const constructed = [
  {
    name: "restart restores missing first targets across messages without duplicating later ones",
    enters: ["message that lost one of its targets"],
    build: (): History => ({
      messages: [
        [mention("two\nlines"), command("deploy", "two\nlines"), mention("two\nlines")],
        [command("status", "two\nlines", { owner: "bot" }), mention("two\nlines")],
      ],
      lost: "of the first part",
    }),
  },
  {
    name: "a command and a mention on opposite sides of the 500-part boundary",
    enters: ["one message spans two backfill pages"],
    build: (): History => ({
      messages: [[
        ...Array.from({ length: 499 }, () => mention("two\nlines")),
        command("deploy", "\u0000"),
        mention("\uD800"),
        command("status", "two\nlines"),
      ]],
      lost: "all",
    }),
  },
  {
    name: "an edit moves a mention and adds another",
    enters: ["edited mentions at startup"],
    build: (): History => ({
      messages: [[mention("\u0000")]],
      edit: [{ kind: "text", odd: "two\nlines" }, mention("\uD800"), mention("\u0000")],
      lost: "all",
    }),
  },
  {
    name: "a redacted edit leaves only its neighbor's targets",
    enters: ["redacted target at startup"],
    build: (): History => ({
      messages: [[mention("\u0000")], [command("deploy", "\u0000")]],
      edit: [mention("two\nlines"), mention("\uD800")],
      redact: true,
      lost: "all",
    }),
  },
  {
    name: "an invocation retains its owner after a refused edit and a replacement",
    enters: ["lost invocation after command ownership changed"],
    build: (): History => ({
      messages: [[command("deploy", "\u0000")]],
      edit: [mention("\u0000")],
      replaceCommand: true,
      lost: "all",
    }),
  },
  {
    name: "a mention whose label has a NUL",
    enters: ["lost mention with text that jsonb refuses"],
    build: (): History => ({ messages: [[mention("\u0000")]], lost: "all" }),
  },
  {
    name: "a command whose arguments have half of a surrogate pair",
    enters: ["lost command with text that jsonb refuses"],
    build: (): History => ({ messages: [[command("deploy", "\uD800")]], lost: "all" }),
  },
  {
    name: "a start with every target in place",
    enters: ["start on text that jsonb refuses"],
    build: (): History => ({ messages: [[mention("a\uDFFF\u0000")]], lost: "none" }),
  },
  {
    name: "targets in whitespace that JavaScript trims",
    enters: ["lost target in unusual whitespace"],
    build: (): History => ({
      messages: [
        [
          mention("\\u0000", "\u00A0"),
          command("deploy", "two\nlines", { owner: "bot", padding: "\u000B\u2003" }),
        ],
      ],
      lost: "all",
    }),
  },
  {
    name: "a message that lost the first of its targets",
    enters: ["message that lost one of its targets"],
    build: (): History => ({
      messages: [[command("deploy", "two\nlines"), mention("\u0000"), command("status", "\\u0000")]],
      lost: "of the first part",
    }),
  },
  {
    name: "several commands in one message",
    enters: ["lost commands of one message"],
    build: (): History => ({
      messages: [
        [
          command("deploy", "two\nlines"),
          command("status", "\\u0000"),
          command("deploy", "\\u0000", { owner: "nobody" }),
        ],
      ],
      lost: "all",
    }),
  },
];

const corrupt =
  (checkpoint: string, value: unknown) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) =>
      observation.checkpoint === checkpoint ? { ...observation, value } : observation,
    );

oracleProperty({
  id: LAW,
  law: {
    statement:
      "The server starts on every message it has accepted, and after a start the targets of each message are the ones its parts name.",
    authority:
      "docs/spec/http-api.md (GET /v1/messages, POST /v1/messages), src/message-targets-backfill.ts",
    limits: "One start at a time. Only parts that an append accepts.",
  },
  owns: ["src/message-targets-backfill.ts"],
  histories: {
    arbitrary: historyArb,
    runs: 40,
    fixedSeeds: [7, 2026],
    states: constructed.flatMap(({ enters }) => enters),
    constructed,
    bases: 1,
  },
  model,
  reached,
  driver: drive,
  check,
  calibrations: [
    {
      name: "rejects a target restored from the history of a redacted message",
      law: LAW,
      history: { constructed: "a redacted edit leaves only its neighbor's targets" },
      corrupt: corrupt("messages targeting the original bot", [0, 1]),
    },
    {
      name: "rejects a start that fails",
      law: LAW,
      history: { constructed: "a start with every target in place" },
      corrupt: corrupt("start", "failed: unsupported Unicode escape sequence"),
    },
    {
      name: "rejects a start that skips a message",
      law: LAW,
      history: { constructed: "a mention whose label has a NUL" },
      corrupt: corrupt("targets after the start", []),
    },
    {
      name: "rejects a restored command that nobody owns",
      law: LAW,
      history: { constructed: "a command whose arguments have half of a surrogate pair" },
      corrupt: corrupt("targets after the start", ["0.0: unregistered deploy"]),
    },
  ],
});
