/**
 * This oracle owns what two instances that share a channel with `src/plugins/connect` end up with.
 *
 * ```ts
 * acme.post("m1")
 * acme.flush({ link: ["answer lost"], meanwhile: { at: "request", op: acme.edit("m1") } })
 * globex.post("m2", { under: "m1" })
 * // …then both flush over a link that works until nothing is pending:
 * // each side has the other's messages, in order, once, and in their latest version
 * ```
 *
 * A message is judged by where its first delivery stood (`docs/spec/connect.md`, What is shared):
 *
 * | The post | The peer has |
 * |---|---|
 * | arrived, and its sender heard so | one copy, which follows every later edit |
 * | arrived, but the answer got lost and the parent was redacted | one copy, as it first arrived |
 * | never arrived, because it or its parent was redacted | none |
 *
 * A copy has no content exactly when its author or the peer's moderator redacted it. Its author, its
 * parent and its place among the other copies of the stream are those of the original.
 *
 * The link loses requests, answers 503 for the peer, or loses the answers to requests that the peer
 * handled. `meanwhile` runs one more write, or a flush by the side's other host or by the peer, at an
 * exact point of a flush, so a history always runs the same way. Each side runs two hosts on one
 * database.
 *
 * Not here: attachments, mentions and signatures (`tests/e2e/connect.test.ts`).
 */
import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { Observation, Verdict } from "@tanstack/oracles";
import { oracleProperty, pass, violation } from "@tanstack/oracles";
import { Predicate, Schema } from "effect";
import type { Arbitrary } from "fast-check";
import { array, constant, constantFrom, nat, oneof, option, record } from "fast-check";
import { afterAll } from "vitest";
import type { SqlDatabase } from "../../src/db.js";
import { createPgliteDatabase } from "../../src/db.js";
import { createConnect, generateConnectKeyPair, migrateConnect } from "../../src/plugins/connect.js";
import type { Connect, ConnectKeyPair } from "../../src/plugins/connect.js";
import { MessageLayer } from "../../src/service.js";
import type { Principal, StreamType } from "../../src/types.js";
import { bootstrapOrg, principalFor } from "../helpers/harness.js";

const LAW = "ml-connect-sync";

type SideName = "acme" | "globex";
type Author = "admin" | "member";
type Fate = "ok" | "busy" | "request lost" | "answer lost";

/** `under` and `which` pick from the messages that exist when the operation starts. */
type Write =
  | { readonly do: "post"; readonly on: SideName; readonly by: Author; readonly under: number | null }
  | { readonly do: "edit" | "redact"; readonly on: SideName; readonly which: number }
  /** Redacts a message that came from the peer. */
  | { readonly do: "moderate"; readonly on: SideName; readonly which: number };

/**
 * A point of a flush: when a request arrives, after the peer handled it, or before that many more
 * statements of the hosts.
 */
type Moment = "request" | "answer" | number;

type Flush = {
  readonly do: "flush";
  readonly on: SideName;
  /** Which of the side's two hosts sends. */
  readonly host: 0 | 1;
  /** What happens to the flush's requests, in order. The rest arrive. */
  readonly link: readonly Fate[];
  readonly meanwhile: { readonly at: Moment; readonly op: Write | "other host" | "peer" } | null;
};

type Op = Write | Flush;
type History = { readonly ops: readonly Op[] };

const onArb = constantFrom<SideName[]>("acme", "globex");
const whichArb = nat(5);

const writeArb: Arbitrary<Write> = oneof(
  {
    weight: 4,
    arbitrary: record({
      do: constant("post" as const),
      on: onArb,
      by: constantFrom<Author[]>("admin", "member"),
      under: option(nat(3)),
    }),
  },
  { weight: 2, arbitrary: record({ do: constant("edit" as const), on: onArb, which: whichArb }) },
  { weight: 1, arbitrary: record({ do: constant("redact" as const), on: onArb, which: whichArb }) },
  { weight: 1, arbitrary: record({ do: constant("moderate" as const), on: onArb, which: whichArb }) },
);

const flushArb: Arbitrary<Flush> = record({
  do: constant("flush" as const),
  on: onArb,
  host: constantFrom<(0 | 1)[]>(0, 1),
  link: array(constantFrom<Fate[]>("ok", "ok", "busy", "request lost", "answer lost"), { maxLength: 3 }),
  meanwhile: option(
    record({
      at: oneof(constantFrom<Moment[]>("request", "answer"), nat(40)),
      op: oneof({ weight: 3, arbitrary: writeArb }, { weight: 1, arbitrary: constantFrom<("other host" | "peer")[]>("other host", "peer") }),
    }),
  ),
});

const historyArb: Arbitrary<History> = record({
  ops: array(oneof({ weight: 2, arbitrary: writeArb }, { weight: 1, arbitrary: flushArb }), {
    minLength: 1,
    maxLength: 14,
  }),
});

const STATES = {
  busy: "the peer is busy",
  requestLost: "a request gets lost",
  retried: "a post that arrived is sent again after a lost answer",
  changedUnheard: "a message changes after its answer got lost",
  changedDuringSend: "a message changes while it is being sent",
  twoHosts: "the other host flushes during a delivery",
  crossed: "the peer sends during a delivery",
  bothReply: "both sides reply to one message",
  parentGone: "a parent is redacted while its reply waits",
  parentGoneDuringSend: "a parent is redacted while its reply is being sent",
  parentGoneUnheard: "a parent is redacted after the answer to its reply got lost",
  parentGoneLater: "a reply is edited after its parent is redacted",
  moderated: "an author edits what the peer's moderator redacted",
} as const;

// ---------------------------------------------------------------------------
// Two instances and the link between them
// ---------------------------------------------------------------------------

type Message = {
  readonly id: string;
  readonly label: string;
  readonly origin: SideName;
  readonly author: Principal;
  readonly parentId: string | null;
  /** Every version, the latest last. */
  readonly versions: string[];
  /** The author redacted it. */
  isRedacted: boolean;
  /** The text of the first post that the peer accepted. */
  arrivedText: string | null;
  /** The sender got the peer's answer to the post. */
  isHeard: boolean;
  /** The peer's moderator redacted the copy. */
  isModerated: boolean;
  /** The side sent what it had to withhold, or what nobody wrote. */
  isLeaked: boolean;
};

/** One history while it runs. */
type Run = {
  readonly connectionId: string;
  readonly hosts: Readonly<Record<SideName, readonly [Connect, Connect]>>;
  /** What happens to the next requests to a side. */
  readonly fates: Readonly<Record<SideName, Fate[]>>;
  /** By their id at their origin. */
  readonly messages: Map<string, Message>;
  readonly reach: (state: string) => void;
  meanwhile: { at: Moment; readonly start: () => Promise<void> } | null;
  /** Id of the message in the request that the peer is handling. */
  inFlight: string | null;
  errors: unknown[];
};

type Side = {
  readonly name: SideName;
  readonly db: SqlDatabase;
  readonly service: MessageLayer;
  readonly principals: Readonly<Record<Author, Principal>>;
  readonly keys: ConnectKeyPair;
  readonly url: string;
};

let run: Run | undefined;

const peerOf = (side: SideName): SideName => (side === "acme" ? "globex" : "acme");

/** Starts the operation that waits for this point. */
const reachMoment = async (moment: "request" | "answer" | "statement"): Promise<void> => {
  const waiting = run?.meanwhile;

  if (run === undefined || waiting === null || waiting === undefined) {
    return;
  }

  if (moment === "statement" && typeof waiting.at === "number" && waiting.at > 0) {
    waiting.at -= 1;
  } else if (waiting.at === moment || (moment === "statement" && waiting.at === 0)) {
    run.meanwhile = null;
    await waiting.start();
  }
};

const IdSchema = Schema.Struct({ id: Schema.String });

const WrittenSchema = Schema.Struct({
  id: Schema.String,
  parts: Schema.Array(Schema.Struct({ text: Schema.String })),
});

const decodeDelivery = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      message: Schema.optional(WrittenSchema),
      edit: Schema.optional(WrittenSchema),
      redaction: Schema.optional(IdSchema),
    }),
  ),
);

const readBody = async (request: IncomingMessage): Promise<Buffer> => {
  const chunks: Buffer[] = [];

  for await (const chunk of request) {
    chunks.push(Buffer.from(chunk));
  }

  return Buffer.concat(chunks);
};

const joinText = (parts: readonly { readonly text?: unknown }[]): string =>
  parts.map(({ text }) => String(text)).join();

/**
 * True if the side may send this text now. A redacted message stays put, and so does a post whose
 * parent is redacted. An edit goes out only after the sender heard that the post arrived.
 */
const isAllowed = async (message: Message, kind: "post" | "edit", text: string): Promise<boolean> => {
  const { db } = (await openedWorld())[message.origin];
  const { id, parentId, isHeard, versions } = message;

  const { rows } = await db.query("SELECT id FROM messages WHERE redacted=1 AND id IN (?,?)", [
    id,
    kind === "post" ? (parentId ?? id) : id,
  ]);

  return rows.length === 0 && (kind === "post" || isHeard) && versions.includes(text);
};

/** Hands a request to the side's first host, unless the link has other plans. */
const deliver = async (
  to: SideName,
  current: Run,
  request: IncomingMessage,
  response: ServerResponse,
): Promise<void> => {
  const body = await readBody(request);
  const fate = current.fates[to].shift() ?? "ok";
  const { message, edit, redaction } = decodeDelivery(body.toString("utf8"));

  if (current.inFlight !== null) {
    current.reach(STATES.crossed);
  }

  current.inFlight = (message ?? edit ?? redaction)?.id ?? null;

  const written = message ?? edit;
  const text = joinText(written?.parts ?? []);
  const sent = current.messages.get(current.inFlight ?? "");

  if (sent?.origin !== peerOf(to)) {
    throw new Error("a side sent a message that isn't its own");
  }

  if (written !== undefined && !(await isAllowed(sent, message === undefined ? "edit" : "post", text))) {
    sent.isLeaked = true;
  }

  await reachMoment("request");

  if (fate === "busy") {
    current.reach(STATES.busy);
    response.writeHead(503).end();

    return;
  }

  if (fate === "request lost") {
    current.reach(STATES.requestLost);
    response.destroy();

    return;
  }

  const headers = new Headers();

  for (const [name, value] of Object.entries(request.headers)) {
    headers.set(name, String(value));
  }

  const answer = await current.hosts[to][0].fetch(
    new Request(`http://127.0.0.1${request.url ?? ""}`, { method: "POST", headers, body: new Uint8Array(body) }),
  );

  const accepted = answer.status === 200 && message !== undefined ? sent : undefined;

  if (accepted !== undefined) {
    if (accepted.arrivedText !== null && !accepted.isHeard) {
      current.reach(STATES.retried);
    }

    accepted.arrivedText ??= text;
  }

  await reachMoment("answer");

  if (fate === "answer lost") {
    response.destroy();

    return;
  }

  if (accepted !== undefined) {
    accepted.isHeard = true;
  }

  response.writeHead(answer.status).end(await answer.text());
};

const closers: (() => Promise<void>)[] = [];

const listen = async (name: SideName): Promise<string> => {
  const server = createServer((request, response) => {
    const current = run;

    if (current === undefined) {
      response.destroy();

      return;
    }

    const outer = current.inFlight;

    deliver(name, current, request, response)
      .catch((error: unknown) => {
        current.errors.push(error);
        response.destroy();
      })
      .finally(() => {
        current.inFlight = outer;
      });
  });

  const listening = Promise.withResolvers<undefined>();

  server.listen(0, "127.0.0.1", () => {
    listening.resolve(undefined);
  });
  await listening.promise;
  closers.push(async () => {
    server.closeAllConnections();
    server.close();
  });

  const address = server.address();

  if (address === null || typeof address === "string") {
    throw new Error("the server has no port");
  }

  return `http://127.0.0.1:${address.port}/connect`;
};

const openSide = async (name: SideName): Promise<Side> => {
  const db = await createPgliteDatabase();

  closers.push(async () => db.close?.());
  await migrateConnect(db);

  const service = new MessageLayer(db);
  const { orgId, admin } = await bootstrapOrg(service, name);
  const member = await principalFor(service, orgId, "member", "agent", ["message:append", "thread:create"]);

  return {
    name,
    db,
    service,
    principals: { admin: { ...admin, scopes: [...admin.scopes, "message:redact"] }, member },
    keys: generateConnectKeyPair(),
    url: await listen(name),
  };
};

type World = Readonly<Record<SideName, Side>>;

let world: Promise<World> | undefined;
let connections = 0;

const openWorld = async (): Promise<World> => ({
  acme: await openSide("acme"),
  globex: await openSide("globex"),
});

const openedWorld = async (): Promise<World> => (world ??= openWorld());

afterAll(async () => {
  for (const close of closers) {
    await close();
  }
});

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

const SeenSchema = Schema.Struct({
  /** Names the message on both sides. */
  label: Schema.String,
  origin: Schema.Literals(["acme", "globex"]),
  /** The actor's name. Another actor of that name in the channel has a number. */
  by: Schema.String,
  under: Schema.NullOr(Schema.String),
  /** Null once redacted. */
  text: Schema.NullOr(Schema.String),
});

const FactsSchema = Schema.Struct({
  label: Schema.String,
  origin: Schema.Literals(["acme", "globex"]),
  /** What the author wrote last, null if the author redacted it. */
  text: Schema.NullOr(Schema.String),
  arrivedText: Schema.NullOr(Schema.String),
  isHeard: Schema.Boolean,
  isModerated: Schema.Boolean,
  isLeaked: Schema.Boolean,
});

type Seen = typeof SeenSchema.Type;
type Facts = typeof FactsSchema.Type;
type View = readonly (Seen & { readonly id: string })[];

const MessageRowSchema = Schema.Struct({ id: Schema.String, idempotency_key: Schema.String });
const decodeMessageRows = Schema.decodeUnknownSync(Schema.Array(MessageRowSchema));

/** Everything in the side's channel, stream by stream and in order. */
const look = async (side: Side, channelId: string, current: Run): Promise<View> => {
  const { admin } = side.principals;
  const threads = await side.service.listThreads(admin, channelId);

  const streams: { id: string; type: StreamType; parent: string | null }[] = [
    { id: channelId, type: "channel", parent: null },
    ...threads.map((thread) => ({ id: thread.id, type: "thread" as const, parent: thread.parentMessageId })),
  ];

  const actors = await side.service.listActorSummaries(admin);
  const names = new Map(actors.map((actor) => [actor.actorId, actor.displayName]));
  const namesakes = new Map<string, string[]>();

  const nameOf = (actorId: string): string => {
    const name = names.get(actorId) ?? "nobody";
    const ids = [...new Set([...(namesakes.get(name) ?? []), actorId])];
    const index = ids.indexOf(actorId);

    namesakes.set(name, ids);

    return index === 0 ? name : `${name} ${index + 1}`;
  };

  const originalOf = async (id: string): Promise<Pick<Seen, "label" | "origin">> => {
    const own = current.messages.get(id);

    if (own !== undefined) {
      return own;
    }

    const { rows } = await side.db.query("SELECT id,idempotency_key FROM messages WHERE id=?", [id]);
    const [row] = decodeMessageRows(rows);
    const remoteId = row?.idempotency_key.replace(`connect:${current.connectionId}:`, "") ?? "";

    return current.messages.get(remoteId) ?? { label: `unknown ${remoteId}`, origin: side.name };
  };

  const seen: (Seen & { readonly id: string })[] = [];

  for (const { id: streamId, type, parent } of streams) {
    const messages = await side.service.listMessages(admin, streamId, { streamType: type, limit: 500 });
    const under = parent === null ? null : (await originalOf(parent)).label;

    for (const message of messages) {
      const { label, origin } = await originalOf(message.id);

      seen.push({
        id: message.id,
        label,
        origin,
        by: nameOf(message.actorId),
        under,
        text:
          message.redacted && message.parts.length === 0
            ? null
            : joinText(message.parts.map(({ payload }) => payload)),
      });
    }
  }

  return seen;
};

const pick = <T>(from: readonly T[], index: number): T | undefined => from[index % from.length];

const textPart = (text: string) => ({ type: "text" as const, payload: { text } });

const openHosts = async (
  side: Side,
  peer: Side,
  id: string,
): Promise<{ channelId: string; hosts: [Connect, Connect] }> => {
  const { admin, member } = side.principals;
  const channelId = await side.service.createChannel(admin, `shared-${id}`, "private");

  await side.service.addChannelMember(admin, channelId, member.actorId);

  const openHost = async () =>
    createConnect({
      db: {
        adapter: side.db.adapter,
        query: async (...args) => {
          await reachMoment("statement");

          return side.db.query(...args);
        },
        tx: async (body) => side.db.tx(body),
        acquireTxClient: async () => side.db.acquireTxClient(),
      },
      service: side.service,
      privateKey: side.keys.privateKey,
      connections: [
        { id, channelId, peer: { name: peer.name, url: peer.url, publicKey: peer.keys.publicKey } },
      ],
      logger: () => undefined,
    });

  return { channelId, hosts: [await openHost(), await openHost()] };
};

/** Runs the operations and then flushes until everything that is owed must have arrived. */
const runHistory = async (
  sides: World,
  channels: Readonly<Record<SideName, string>>,
  current: Run,
  ops: readonly Op[],
): Promise<void> => {
  let edits = 0;

  const post = async (side: Side, by: Author, parent: View[number] | undefined): Promise<void> => {
    const channelId = channels[side.name];
    const label = `m${current.messages.size + 1}`;
    const author = side.principals[by];
    const threads = await side.service.listThreads(author, channelId);

    const threadId =
      parent === undefined
        ? undefined
        : (threads.find((thread) => thread.parentMessageId === parent.id)?.id ??
          (await side.service.createThread(author, channelId, parent.id, "private")));

    const { messageId } = await side.service.appendMessage(author, {
      streamId: threadId ?? channelId,
      streamType: threadId === undefined ? "channel" : "thread",
      parts: [textPart(label)],
      idempotencyKey: `${current.connectionId} ${label}`,
    });

    if (messageId === null) {
      throw new Error("the post was denied");
    }

    current.messages.set(messageId, {
      id: messageId,
      label,
      origin: side.name,
      author,
      parentId: parent?.id ?? null,
      versions: [label],
      isRedacted: false,
      arrivedText: null,
      isHeard: false,
      isModerated: false,
      isLeaked: false,
    });
  };

  /** The peer has the message, and its sender doesn't know. */
  const isUnheard = ({ id, arrivedText, isHeard }: Message): boolean =>
    arrivedText !== null && !isHeard && id !== current.inFlight;

  const reportChange = (message: Message, isEdit: boolean, view: View): void => {
    if (isUnheard(message)) {
      current.reach(STATES.changedUnheard);
    }

    if (message.id === current.inFlight) {
      current.reach(STATES.changedDuringSend);
    }

    if (isEdit && message.isModerated) {
      current.reach(STATES.moderated);
    }

    const parent = view.find(({ id }) => id === message.parentId);

    if (isEdit && message.isHeard && parent?.text === null) {
      current.reach(STATES.parentGoneLater);
    }
  };

  /** Reports what the redaction of a message on `side` means for the side's own replies to it. */
  const reportParentGone = (side: SideName, id: string): void => {
    for (const reply of current.messages.values()) {
      if (reply.origin !== side || reply.parentId !== id) {
        continue;
      }

      if (isUnheard(reply)) {
        current.reach(STATES.parentGoneUnheard);
      } else if (reply.id === current.inFlight) {
        current.reach(STATES.parentGoneDuringSend);
      } else if (reply.arrivedText === null) {
        current.reach(STATES.parentGone);
      }
    }
  };

  const write = async (op: Write): Promise<void> => {
    const side = sides[op.on];
    const view = await look(side, channels[op.on], current);

    if (op.do === "post") {
      const parents = view.filter(({ under }) => under === null);

      return post(side, op.by, op.under === null ? undefined : pick(parents, op.under));
    }

    const isOwn = op.do !== "moderate";

    const target = pick(
      view.filter(({ origin, text }) => (origin === op.on) === isOwn && text !== null),
      op.which,
    );

    const message = [...current.messages.values()].find(({ label }) => label === target?.label);

    if (target === undefined || message === undefined) {
      return undefined;
    }

    reportChange(message, op.do === "edit", view);

    if (op.do === "edit") {
      edits += 1;

      const text = `${message.label} v${edits}`;

      message.versions.push(text);

      return side.service.editMessage(message.author, target.id, [textPart(text)]);
    }

    reportParentGone(op.on, target.id);

    if (isOwn) {
      message.isRedacted = true;

      return side.service.redactMessage(message.author, target.id);
    }

    message.isModerated = true;

    return side.service.redactMessage(side.principals.admin, target.id);
  };

  const flush = async (on: SideName, host: 0 | 1): Promise<void> => {
    await current.hosts[on][host].flush();

    if (current.errors.length > 0) {
      throw new AggregateError(current.errors, "a request failed");
    }
  };

  const runInside = async (
    op: Write | "other host" | "peer",
    { on, host }: Flush,
  ): Promise<void> => {
    if (op === "peer") {
      return flush(peerOf(on), 0);
    }

    if (op === "other host") {
      if (current.inFlight !== null) {
        current.reach(STATES.twoHosts);
      }

      return flush(on, host === 0 ? 1 : 0);
    }

    return write(op);
  };

  for (const op of ops) {
    if (op.do === "flush") {
      const { meanwhile } = op;
      const fates = current.fates[peerOf(op.on)];

      fates.push(...op.link);
      current.meanwhile =
        meanwhile === null
          ? null
          : { at: meanwhile.at, start: async () => runInside(meanwhile.op, op) };
      await flush(op.on, op.host);
      current.meanwhile = null;
      fates.splice(0);
    } else {
      await write(op);
    }
  }

  for (let attempt = 0; attempt < 3; attempt += 1) {
    await flush("acme", 0);
    await flush("globex", 0);
  }
};

const drive = async (
  { ops }: History,
  observe: (checkpoint: string, value: unknown) => void,
): Promise<void> => {
  const sides = await openedWorld();
  const connectionId = `c${(connections += 1)}`;
  const acme = await openHosts(sides.acme, sides.globex, connectionId);
  const globex = await openHosts(sides.globex, sides.acme, connectionId);
  const channels = { acme: acme.channelId, globex: globex.channelId };

  const current: Run = {
    connectionId,
    hosts: { acme: acme.hosts, globex: globex.hosts },
    fates: { acme: [], globex: [] },
    messages: new Map(),
    reach: (state) => {
      observe("reach", state);
    },
    meanwhile: null,
    inFlight: null,
    errors: [],
  };

  const appends: Record<SideName, string[]> = { acme: [], globex: [] };

  const unsubscribe = [sides.acme, sides.globex].map(({ service, name }) =>
    service.bus.subscribe((event) => {
      const { messageId } = event.payload;

      appends[name].push(Predicate.isString(messageId) ? messageId : "unknown");
    }, { types: ["message.appended"] }),
  );

  run = current;

  try {
    await runHistory(sides, channels, current, ops);

    for (const side of [sides.acme, sides.globex]) {
      const view = await look(side, channels[side.name], current);
      const labels = new Map(view.map(({ id, label }) => [id, label]));

      observe(`${side.name} appends`, appends[side.name].map((id) => labels.get(id) ?? "unknown"));

      const [status] = await current.hosts[side.name][0].status();

      observe(
        side.name,
        view.map(({ id: _, ...message }) => message),
      );
      observe(`${side.name} link`, {
        pendingStreams: status?.pendingStreams,
        rejectedMessages: status?.rejectedMessages,
      });

      const replies = view.filter(({ under }) => under !== null);

      if (
        replies.some(({ under, origin }) =>
          replies.some((other) => other.under === under && other.origin !== origin),
        )
      ) {
        observe("reach", STATES.bothReply);
      }
    }

    observe(
      "deliveries",
      [...current.messages.values()].map(
        ({ label, origin, versions, isRedacted, arrivedText, isHeard, isModerated, isLeaked }) => ({
          label,
          origin,
          text: isRedacted ? null : versions.at(-1),
          arrivedText,
          isHeard,
          isModerated,
          isLeaked,
        }),
      ),
    );
  } finally {
    for (const stop of unsubscribe) {
      stop();
    }

    run = undefined;
    await Promise.all([...acme.hosts, ...globex.hosts].map(async (host) => host.stop()));
  }
};

// ---------------------------------------------------------------------------
// Checker
// ---------------------------------------------------------------------------

const decodeSeen = Schema.decodeUnknownSync(Schema.Array(SeenSchema));
const decodeFacts = Schema.decodeUnknownSync(Schema.Array(FactsSchema));

const at = (trace: readonly Observation[], checkpoint: string): unknown =>
  trace.find((observation) => observation.checkpoint === checkpoint)?.value;

/** What is wrong with one message and its copies, or null. */
const judge = (
  message: Seen,
  copies: readonly Seen[],
  { text, arrivedText, isHeard, isModerated, isLeaked }: Facts,
  isParentGone: boolean,
): string | null => {
  if (message.text !== text) {
    return "the original isn't what its author wrote";
  }

  if (isLeaked) {
    return "the side sent what it had to withhold, or what nobody wrote";
  }

  const [copy] = copies;

  if (copy === undefined) {
    const isOwed = arrivedText !== null || (text !== null && !isParentGone);

    return isOwed ? "the peer never got a message" : null;
  }

  if (copies.length > 1) {
    return "the peer has two copies of a message";
  }

  if (arrivedText === null) {
    return "the peer has a message that never arrived";
  }

  if (copy.under !== message.under || copy.by !== `${message.by} (${message.origin})`) {
    return "the copy has another author or parent";
  }

  if (text === null || isModerated) {
    return copy.text === null ? null : "the copy shows what was redacted";
  }

  if (copy.text === null) {
    return "the copy was redacted by nobody";
  }

  // The sender withholds the reply and its edits when it would have to send the reply again.
  const expected = isParentGone && !isHeard ? arrivedText : text;

  return copy.text === expected ? null : "the copy isn't the right version";
};

const checkCopies = (
  origin: SideName,
  own: readonly Seen[],
  peer: readonly Seen[],
  facts: readonly Facts[],
): Verdict => {
  for (const delivery of facts.filter((candidate) => candidate.origin === origin)) {
    const copies = peer.filter(({ label }) => label === delivery.label);
    const [message, second] = own.filter(({ label }) => label === delivery.label);
    const parent = own.find(({ label }) => label === message?.under);

    const detail =
      message === undefined || second !== undefined
        ? "the original is gone or doubled"
        : judge(message, copies, delivery, parent?.text === null);

    if (detail !== null) {
      return violation(peerOf(origin), detail, LAW, { actual: copies, expected: message ?? null });
    }
  }

  return pass;
};

const checkOrder = (origin: SideName, own: readonly Seen[], peer: readonly Seen[]): Verdict => {
  const labelsIn = (view: readonly Seen[], under: string | null): string[] =>
    view
      .filter((message) => message.origin === origin && message.under === under)
      .map(({ label }) => label);

  for (const under of new Set(own.map((message) => message.under))) {
    const copied = labelsIn(peer, under);
    const expected = labelsIn(own, under).filter((label) => copied.includes(label));

    if (JSON.stringify(copied) !== JSON.stringify(expected)) {
      return violation(peerOf(origin), "the copies are out of order", LAW, {
        actual: copied,
        expected,
      });
    }
  }

  return pass;
};

const checkLink = (trace: readonly Observation[], side: SideName): Verdict => {
  const actual = at(trace, `${side} link`);
  const expected = { pendingStreams: 0, rejectedMessages: 0 };

  return JSON.stringify(actual) === JSON.stringify(expected)
    ? pass
    : violation(side, "the side still waits, or the peer refused a message", LAW, {
        actual,
        expected,
      });
};

const checkAppends = (trace: readonly Observation[], side: SideName, view: readonly Seen[]): Verdict => {
  const actual = at(trace, `${side} appends`);
  const expected = view.map(({ label }) => label);

  return Array.isArray(actual) && actual.length === expected.length &&
    new Set(actual).size === expected.length && expected.every((label) => actual.includes(label))
    ? pass
    : violation(side, "each local or copied message must publish exactly one append", LAW, {
        actual,
        expected,
      });
};

const check = (_: History, trace: readonly Observation[]): Verdict => {
  const seen = { acme: decodeSeen(at(trace, "acme")), globex: decodeSeen(at(trace, "globex")) };
  const facts = decodeFacts(at(trace, "deliveries"));
  const stranger = [...seen.acme, ...seen.globex].find(({ label }) => label.startsWith("unknown"));

  if (stranger !== undefined) {
    return violation("acme", "a side has a message that nobody posted", LAW, {
      actual: stranger,
      expected: null,
    });
  }

  return (
    [
      checkCopies("acme", seen.acme, seen.globex, facts),
      checkCopies("globex", seen.globex, seen.acme, facts),
      checkOrder("acme", seen.acme, seen.globex),
      checkOrder("globex", seen.globex, seen.acme),
      checkAppends(trace, "acme", seen.acme),
      checkAppends(trace, "globex", seen.globex),
      checkLink(trace, "acme"),
      checkLink(trace, "globex"),
    ].find(({ kind }) => kind !== "pass") ?? pass
  );
};

const post = (on: SideName, under: number | null = null): Write => ({ do: "post", on, by: "member", under });
const edit = (on: SideName, which = 0): Write => ({ do: "edit", on, which });
const redact = (on: SideName, which = 0): Write => ({ do: "redact", on, which });
const moderate = (on: SideName, which = 0): Write => ({ do: "moderate", on, which });
const flush = (on: SideName, ...link: Fate[]): Flush => ({
  do: "flush",
  on,
  host: 0,
  link,
  meanwhile: null,
});

const during = (on: SideName, moment: Moment, op: Write | "other host" | "peer"): Flush => ({
  ...flush(on),
  meanwhile: { at: moment, op },
});

const constructed = [
  {
    enters: STATES.retried,
    name: "lost answers and a busy peer across hosts with edits and replies",
    ops: [
      post("acme"),
      post("acme"),
      flush("acme", "answer lost"),
      edit("acme"),
      { ...flush("acme", "busy"), host: 1 },
      flush("acme", "request lost"),
      edit("acme"),
      { ...flush("acme", "answer lost"), host: 1 },
      post("globex", 0),
      post("acme", 0),
      flush("acme"),
      flush("globex", "answer lost"),
      edit("globex"),
    ],
  },
  {
    enters: STATES.retried,
    ops: [
      post("acme"),
      flush("acme", "answer lost"),
      { ...flush("acme", "answer lost"), host: 1 },
      edit("acme"),
      flush("acme"),
      post("globex", 0),
      flush("globex", "answer lost"),
      { ...flush("globex"), host: 1 },
    ],
  },
  {
    enters: STATES.busy,
    ops: [post("acme"), post("acme"), flush("acme", "busy"), flush("acme", "ok", "busy")],
  },
  {
    enters: STATES.requestLost,
    ops: [post("acme"), post("globex"), flush("acme", "request lost"), post("acme")],
  },
  {
    enters: STATES.changedUnheard,
    ops: [
      post("acme"),
      post("globex"),
      flush("acme", "answer lost"),
      flush("globex", "answer lost"),
      edit("acme"),
      redact("globex"),
    ],
  },
  {
    enters: STATES.changedDuringSend,
    ops: [
      post("acme"),
      during("acme", "request", edit("acme")),
      post("globex"),
      during("globex", "answer", redact("globex")),
    ],
  },
  {
    enters: STATES.twoHosts,
    ops: [post("acme"), post("acme"), during("acme", "request", "other host"), edit("acme")],
  },
  {
    enters: STATES.crossed,
    ops: [post("acme"), post("globex"), during("acme", "request", "peer")],
  },
  {
    enters: STATES.bothReply,
    ops: [post("acme"), flush("acme"), post("acme", 0), post("globex", 0), post("globex", 0)],
  },
  {
    enters: STATES.parentGone,
    ops: [post("acme"), flush("acme"), post("acme", 0), redact("acme"), flush("acme"), edit("acme")],
  },
  {
    enters: STATES.parentGoneDuringSend,
    ops: [
      post("acme"),
      flush("acme"),
      post("acme", 0),
      during("acme", "request", redact("acme")),
      edit("acme"),
    ],
  },
  {
    enters: STATES.parentGoneUnheard,
    ops: [
      post("acme"),
      flush("acme"),
      post("acme", 0),
      flush("acme", "answer lost"),
      redact("acme"),
      edit("acme"),
    ],
  },
  {
    enters: STATES.parentGoneLater,
    ops: [post("acme"), post("acme", 0), flush("acme"), redact("acme"), edit("acme")],
  },
  {
    enters: STATES.moderated,
    ops: [post("acme"), flush("acme"), moderate("globex"), edit("acme"), post("globex", 0)],
  },
] as const satisfies readonly { readonly name?: string; readonly enters: string; readonly ops: History["ops"] }[];

const corrupt =
  (side: SideName, change: (seen: readonly Seen[]) => readonly Seen[]) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) =>
      observation.checkpoint === side
        ? { ...observation, value: change(decodeSeen(observation.value)) }
        : observation,
    );

const withText = (change: (message: Seen) => string | null) => (seen: readonly Seen[]) =>
  seen.map((message) => (message.origin === "acme" ? { ...message, text: change(message) } : message));

oracleProperty({
  id: LAW,
  law: {
    statement:
      "Once the link works, the peer has one copy of every message whose own content and parent weren't redacted, in its latest version, by the same author, under the same parent and in the same order. A copy whose delivery the sender heard of follows every later change, and it has no content exactly when its author or the peer's moderator redacted it. No post is sent after it or its parent was redacted, no edit of a post that was withheld, and the originals stay as their authors wrote them. Each side publishes one append per message even after retries.",
    authority: "docs/spec/connect.md (What is shared; Delivery)",
    limits: "Text messages, two hosts per side on one database, and a link that works in the end.",
  },
  owns: [
    "src/plugins/connect/outbound.ts#flushLink",
    "src/plugins/connect/changes.ts#listChanges",
    "src/plugins/connect/changes.ts#isWithdrawn",
    "src/plugins/connect/changes.ts#pendingStreams",
    "src/plugins/connect/inbound.ts#receiveDelivery",
    "src/plugins/connect/claims.ts#withClaim",
  ],
  histories: {
    arbitrary: historyArb,
    runs: 25,
    fixedSeeds: [7, 2026],
    states: Object.values(STATES),
    constructed: constructed.map((entry) => ({
      name: "name" in entry ? entry.name : entry.enters,
      enters: [entry.enters],
      build: (): History => ({ ops: entry.ops }),
    })),
    bases: 1,
  },
  model: () => null,
  driver: drive,
  check,
  calibrations: [
    {
      name: "rejects a repeated append notification on a retried delivery",
      law: LAW,
      difference: "publish exactly one append",
      history: { constructed: STATES.retried },
      corrupt: (trace) => trace.map((entry) =>
        entry.checkpoint === "globex appends"
          ? { ...entry, value: ["m1", "m1", "m2"] }
          : entry,
      ),
    },
    {
      name: "rejects a second copy",
      law: LAW,
      difference: "two copies",
      history: { constructed: STATES.busy },
      corrupt: corrupt("globex", (seen) => [...seen, ...seen.slice(0, 1)]),
    },
    {
      name: "rejects a missing copy",
      law: LAW,
      difference: "never got a message",
      history: { constructed: STATES.requestLost },
      corrupt: corrupt("globex", (seen) => seen.filter(({ origin }) => origin === "globex")),
    },
    {
      name: "rejects a missing copy of a reply that arrived before its parent was redacted",
      law: LAW,
      difference: "never got a message",
      history: { constructed: STATES.parentGoneLater },
      corrupt: corrupt("globex", (seen) => seen.filter(({ under }) => under === null)),
    },
    {
      name: "rejects a reply that is sent after its parent was redacted",
      law: LAW,
      difference: "had to withhold",
      history: { constructed: STATES.parentGone },
      corrupt: (trace) =>
        trace.map((observation) =>
          observation.checkpoint === "deliveries"
            ? {
                ...observation,
                value: decodeFacts(observation.value).map((facts) => ({
                  ...facts,
                  isLeaked: facts.label === "m2",
                })),
              }
            : observation,
        ),
    },
    {
      name: "rejects an edit that should have been withheld",
      law: LAW,
      difference: "isn't the right version",
      history: { constructed: STATES.parentGoneUnheard },
      corrupt: corrupt(
        "globex",
        withText(({ text }) => (text === null ? null : "m2 v1")),
      ),
    },
    {
      name: "rejects a copy without content of a reply that was withheld",
      law: LAW,
      difference: "never arrived",
      history: { constructed: STATES.parentGone },
      corrupt: corrupt("globex", (seen) => [
        ...seen,
        { label: "m2", origin: "acme", by: "member (acme)", under: "m1", text: null },
      ]),
    },
    {
      name: "rejects a missing original",
      law: LAW,
      difference: "gone or doubled",
      history: { constructed: STATES.busy },
      corrupt: corrupt("acme", (seen) => seen.slice(1)),
    },
    {
      name: "rejects an original that the peer's moderator redacted",
      law: LAW,
      difference: "isn't what its author wrote",
      history: { constructed: STATES.moderated },
      corrupt: corrupt("acme", withText(() => null)),
    },
    {
      name: "rejects a reply outside its thread",
      law: LAW,
      difference: "another author or parent",
      history: { constructed: STATES.bothReply },
      corrupt: corrupt("acme", (seen) =>
        seen.map((message) => (message.origin === "globex" ? { ...message, under: null } : message)),
      ),
    },
    {
      name: "rejects an old version",
      law: LAW,
      difference: "isn't the right version",
      history: { constructed: STATES.changedUnheard },
      corrupt: corrupt("globex", withText(({ label }) => label)),
    },
    {
      name: "rejects an old version of a reply that arrived before its parent was redacted",
      law: LAW,
      difference: "isn't the right version",
      history: { constructed: STATES.parentGoneLater },
      corrupt: corrupt(
        "globex",
        withText(({ text, label }) => (text === null ? null : label)),
      ),
    },
    {
      name: "rejects content that a moderator redacted",
      law: LAW,
      difference: "shows what was redacted",
      history: { constructed: STATES.moderated },
      corrupt: corrupt("globex", withText(({ label }) => label)),
    },
    {
      name: "rejects a redaction that nobody made",
      law: LAW,
      difference: "redacted by nobody",
      history: { constructed: STATES.busy },
      corrupt: corrupt("globex", withText(() => null)),
    },
    {
      name: "rejects copies out of order",
      law: LAW,
      difference: "out of order",
      history: { constructed: STATES.busy },
      corrupt: corrupt("globex", (seen) => seen.toReversed()),
    },
  ],
});
