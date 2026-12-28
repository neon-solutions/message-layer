/**
 * This oracle owns what two instances that share a channel with `src/plugins/connect` end up with.
 *
 * ```ts
 * acme.post("m1") & acme.flush({ link: ["answer lost"] }) & acme.edit("m1")
 * globex.post("m2", { under: "m1" }) & acme.redact("m1")
 * // …then both flush over a link that works until nothing is pending:
 * // each side has the other's messages, in order, once, and in their latest version
 * ```
 *
 * What the law owes to every message, seen from the instance where it was posted, its origin:
 *
 * 1. **Once.** The peer has at most one copy, and nothing that nobody posted.
 * 2. **Complete.** The peer has a copy, under its copy of the same parent and by the same author,
 *    unless the message or its parent was redacted.
 * 3. **Latest.** The copy has the latest version. A message that was redacted has no content at the
 *    peer, and a copy that the peer's moderator redacted stays redacted.
 * 4. **Ordered.** Copies of messages from one stream are in that stream's order.
 *
 * A reply whose parent is redacted at its origin is held back, or keeps the version that got out
 * before, so only its content after its own redaction is owed.
 *
 * The model is the origin itself: what a side holds of its own messages after the last write. The
 * link loses requests, answers 503 for the peer, or loses the answers to requests that the peer
 * handled. The operations of a round run at once, so posts, edits and redactions land in the middle
 * of deliveries.
 *
 * Each side runs two hosts on one database, which send and receive in turns.
 *
 * Not here: attachments, mentions and signatures (`tests/e2e/connect.test.ts`).
 */
import { createServer } from "node:http";
import type { Server } from "node:http";
import type { Observation, Verdict } from "@tanstack/oracles";
import { oracleProperty, pass, violation } from "@tanstack/oracles";
import { Schema } from "effect";
import type { Arbitrary } from "fast-check";
import { array, constant, constantFrom, nat, oneof, option, record } from "fast-check";
import { afterAll } from "vitest";
import type { SqlDatabase } from "../../src/db.js";
import { createPgliteDatabase } from "../../src/db.js";
import { createConnect, generateConnectKeyPair, migrateConnect } from "../../src/plugins/connect.js";
import type { Connect, ConnectKeyPair } from "../../src/plugins/connect.js";
import { MessageLayer } from "../../src/service.js";
import type { Principal, StreamType } from "../../src/types.js";
import { ValidationError } from "../../src/types.js";
import { bootstrapOrg, principalFor } from "../helpers/harness.js";

const LAW = "ml-connect-sync";

type SideName = "acme" | "globex";
type Fate = "ok" | "busy" | "request lost" | "answer lost";

/** `under` and `which` pick from the messages that exist when the round starts. */
type Op =
  | { readonly do: "post"; readonly on: SideName; readonly by: Author; readonly under: number | null }
  | { readonly do: "edit" | "redact"; readonly on: SideName; readonly which: number }
  /** Redacts a message that came from the peer. */
  | { readonly do: "moderate"; readonly on: SideName; readonly which: number }
  | {
      readonly do: "flush";
      readonly on: SideName;
      /** Which of the side's two hosts sends. */
      readonly host: 0 | 1;
      readonly link: readonly Fate[];
    };

type Author = "admin" | "member";

/** Rounds run one after the other, the operations of a round at once. */
type History = { readonly rounds: readonly (readonly Op[])[] };

const onArb = constantFrom<SideName[]>("acme", "globex");

const opArb: Arbitrary<Op> = oneof(
  {
    weight: 4,
    arbitrary: record({
      do: constant("post" as const),
      on: onArb,
      by: constantFrom<Author[]>("admin", "member"),
      under: option(nat(3)),
    }),
  },
  { weight: 2, arbitrary: record({ do: constant("edit" as const), on: onArb, which: nat(5) }) },
  { weight: 1, arbitrary: record({ do: constant("redact" as const), on: onArb, which: nat(5) }) },
  { weight: 1, arbitrary: record({ do: constant("moderate" as const), on: onArb, which: nat(5) }) },
  {
    weight: 4,
    arbitrary: record({
      do: constant("flush" as const),
      on: onArb,
      host: constantFrom<(0 | 1)[]>(0, 1),
      link: array(constantFrom<Fate[]>("ok", "ok", "busy", "request lost", "answer lost"), { maxLength: 3 }),
    }),
  },
);

const historyArb: Arbitrary<History> = record({
  rounds: array(array(opArb, { minLength: 1, maxLength: 4 }), { minLength: 1, maxLength: 6 }),
});

// ---------------------------------------------------------------------------
// Two instances and the link between them
// ---------------------------------------------------------------------------

type Side = {
  readonly name: SideName;
  readonly db: SqlDatabase;
  readonly service: MessageLayer;
  readonly principals: Readonly<Record<Author, Principal>>;
  readonly keys: ConnectKeyPair;
  readonly server: Server;
  readonly url: string;
  /** This side's part of the histories that run, by connection id. */
  readonly shares: Map<string, Share>;
};

type Share = {
  readonly hosts: readonly [Connect, Connect];
  /** What happens to the next requests to this side. */
  readonly fates: Fate[];
  /** Ids of messages that this side handled while the sender never heard of it. */
  readonly unheard: Set<string>;
};

const decodeSent = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({ message: Schema.optional(Schema.Struct({ id: Schema.String })) }),
  ),
);

const listen = async (shares: Side["shares"]): Promise<{ server: Server; url: string }> => {
  let requests = 0;

  const server = createServer((request, response) => {
    void (async () => {
      const share = shares.get(String(request.headers["x-connect-id"]));
      const fate = share?.fates.shift() ?? "ok";
      const chunks: Buffer[] = [];

      for await (const chunk of request) {
        chunks.push(Buffer.from(chunk));
      }

      if (share === undefined || fate === "request lost") {
        response.destroy();

        return;
      }

      if (fate === "busy") {
        response.writeHead(503).end();

        return;
      }

      const body = Buffer.concat(chunks);

      const headers = new Headers();

      for (const [name, value] of Object.entries(request.headers)) {
        headers.set(name, String(value));
      }

      const answer = await share.hosts[(requests += 1) % 2 === 0 ? 0 : 1].fetch(
        new Request(`http://127.0.0.1${request.url ?? ""}`, {
          method: "POST",
          headers,
          body,
        }),
      );

      if (fate === "answer lost") {
        const { message } = decodeSent(body.toString("utf8"));

        if (message !== undefined) {
          share.unheard.add(message.id);
        }

        response.destroy();

        return;
      }

      response.writeHead(answer.status).end(await answer.text());
    })();
  });

  const listening = Promise.withResolvers<undefined>();

  server.listen(0, "127.0.0.1", () => {
    listening.resolve(undefined);
  });
  await listening.promise;

  const address = server.address();

  if (address === null || typeof address === "string") {
    throw new Error("the server has no port");
  }

  return { server, url: `http://127.0.0.1:${address.port}/connect` };
};

const openSide = async (name: SideName): Promise<Side> => {
  const db = await createPgliteDatabase();

  await migrateConnect(db);

  const service = new MessageLayer(db);
  const { orgId, admin } = await bootstrapOrg(service, name);
  const member = await principalFor(service, orgId, "member", "agent", ["message:append", "thread:create"]);
  const shares: Side["shares"] = new Map();

  return {
    name,
    db,
    service,
    principals: { admin: { ...admin, scopes: [...admin.scopes, "message:redact"] }, member },
    keys: generateConnectKeyPair(),
    shares,
    ...(await listen(shares)),
  };
};

const STATES = {
  busy: "the peer is busy",
  requestLost: "a request gets lost",
  changedUnheard: "a message changes after its answer got lost",
  changedDuringSend: "a message changes while it is being sent",
  twoHosts: "both hosts of a side send at once",
  bothReply: "both sides reply to one message",
  parentGone: "a parent is redacted while its reply waits",
  moderated: "an author edits what the peer's moderator redacted",
} as const;

type World = Readonly<Record<SideName, Side>>;

let world: Promise<World> | undefined;
let connections = 0;

const openWorld = async (): Promise<World> => ({
  acme: await openSide("acme"),
  globex: await openSide("globex"),
});

afterAll(async () => {
  if (world === undefined) {
    return;
  }

  for (const { db, server } of Object.values(await world)) {
    server.closeAllConnections();
    server.close();
    await db.close?.();
  }
});

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

/** A side's part of one history. */
type Shared = Side & Share & { readonly id: string; readonly channelId: string };

const openShare = async (side: Side, peer: Side, id: string): Promise<Shared> => {
  const { admin, member } = side.principals;
  const channelId = await side.service.createChannel(admin, `shared-${id}`, "private");

  await side.service.addChannelMember(admin, channelId, member.actorId);

  const openHost = async () =>
    createConnect({
      db: side.db,
      service: side.service,
      privateKey: side.keys.privateKey,
      connections: [
        { id, channelId, peer: { name: peer.name, url: peer.url, publicKey: peer.keys.publicKey } },
      ],
      logger: () => undefined,
    });

  const share: Share = { hosts: [await openHost(), await openHost()], fates: [], unheard: new Set() };

  side.shares.set(id, share);

  return { ...side, ...share, id, channelId };
};

const SeenSchema = Schema.Struct({
  /** Names the message on both sides. */
  label: Schema.String,
  origin: Schema.Literals(["acme", "globex"]),
  by: Schema.String,
  under: Schema.NullOr(Schema.String),
  stream: Schema.String,
  /** Null once redacted. */
  text: Schema.NullOr(Schema.String),
});

type Seen = typeof SeenSchema.Type;

const MessageRowSchema = Schema.Struct({ id: Schema.String, idempotency_key: Schema.String });

type Labels = Map<string, { readonly label: string; readonly origin: SideName }>;

/** Everything in the side's copy of the channel, stream by stream and in order. */
const look = async (side: Shared, labels: Labels): Promise<(Seen & { readonly id: string })[]> => {
  const { admin } = side.principals;
  const threads = await side.service.listThreads(admin, side.channelId);

  const streams: { id: string; type: StreamType; parent: string | null }[] = [
    { id: side.channelId, type: "channel", parent: null },
    ...threads.map((thread) => ({ id: thread.id, type: "thread" as const, parent: thread.parentMessageId })),
  ];

  const names = new Map(
    (await side.service.listActorSummaries(admin)).map((actor) => [actor.actorId, actor.displayName]),
  );

  const nameOf = async (id: string) => {
    const own = labels.get(id);

    if (own !== undefined) {
      return own;
    }

    const { rows } = await side.db.query("SELECT id,idempotency_key FROM messages WHERE id=?", [id]);
    const [row] = Schema.decodeUnknownSync(Schema.Array(MessageRowSchema))(rows);
    const remoteId = row?.idempotency_key.replace(`connect:${side.id}:`, "") ?? "";

    return labels.get(remoteId) ?? { label: `unknown ${remoteId}`, origin: side.name };
  };

  const seen: (Seen & { readonly id: string })[] = [];

  for (const [index, { id: streamId, type, parent }] of streams.entries()) {
    const messages = await side.service.listMessages(admin, streamId, { streamType: type, limit: 500 });

    for (const message of messages) {
      seen.push({
        id: message.id,
        ...(await nameOf(message.id)),
        by: names.get(message.actorId) ?? "nobody",
        under: parent === null ? null : (await nameOf(parent)).label,
        stream: String(index),
        text: message.redacted ? null : message.parts.map(({ payload }) => payload.text).join(),
      });
    }
  }

  return seen;
};

const peerOf = (side: SideName): SideName => (side === "acme" ? "globex" : "acme");

const pick = <T>(from: readonly T[], index: number): T | undefined => from[index % from.length];

const textPart = (text: string) => ({ type: "text" as const, payload: { text } });

const drive = async (
  { rounds }: History,
  observe: (checkpoint: string, value: unknown) => void,
): Promise<void> => {
  world ??= openWorld();
  const { acme, globex } = await world;
  const id = `c${(connections += 1)}`;
  const labels: Labels = new Map();

  const sides = { acme: await openShare(acme, globex, id), globex: await openShare(globex, acme, id) };
  const authors = new Map<string, Principal>();
  let posts = 0;
  let edits = 0;

  const post = async (
    side: Shared,
    by: Author,
    parent: { readonly id: string } | undefined,
  ): Promise<void> => {
    const label = `m${(posts += 1)}`;
    const author = side.principals[by];
    const threads = await side.service.listThreads(author, side.channelId);

    const threadId =
      parent === undefined
        ? undefined
        : (threads.find((thread) => thread.parentMessageId === parent.id)?.id ??
          (await side.service.createThread(author, side.channelId, parent.id, "private")));

    const { messageId } = await side.service.appendMessage(author, {
      streamId: threadId ?? side.channelId,
      streamType: threadId === undefined ? "channel" : "thread",
      parts: [textPart(label)],
      idempotencyKey: `${id} ${label}`,
    });

    if (messageId === null) {
      throw new Error("the post was denied");
    }

    labels.set(messageId, { label, origin: side.name });
    authors.set(messageId, author);
  };

  type View = Awaited<ReturnType<typeof look>>;

  /** Reports what is special about a change to `target` at this moment. */
  const reportChange = (
    op: Op,
    target: View[number],
    { here, there, ops }: { readonly here: View; readonly there: View; readonly ops: readonly Op[] },
  ): void => {
    const copy = there.find(({ label }) => label === target.label);
    const isThere = (label: string): boolean => there.some((message) => message.label === label);

    if (sides[peerOf(op.on)].unheard.has(target.id)) {
      observe("reach", STATES.changedUnheard);
    }

    if (!isThere(target.label) && ops.some((other) => other.do === "flush" && other.on === op.on)) {
      observe("reach", STATES.changedDuringSend);
    }

    if (op.do === "edit" && copy?.text === null) {
      observe("reach", STATES.moderated);
    }

    const hasWaitingReply = here.some(
      ({ label, origin, under }) => under === target.label && origin === op.on && !isThere(label),
    );

    if (op.do !== "edit" && hasWaitingReply) {
      observe("reach", STATES.parentGone);
    }
  };

  const run = async (op: Op, seen: Readonly<Record<SideName, View>>, ops: readonly Op[]) => {
    const side = sides[op.on];
    const here = seen[op.on];
    const there = seen[peerOf(op.on)];

    switch (op.do) {
      case "post": {
        const parents = here.filter(({ under }) => under === null);

        return post(side, op.by, op.under === null ? undefined : pick(parents, op.under));
      }
      case "edit":
      case "redact": {
        const target = pick(
          here.filter(({ origin }) => origin === op.on),
          op.which,
        );

        const author = authors.get(target?.id ?? "");

        if (target === undefined || author === undefined || target.text === null) {
          return undefined;
        }

        reportChange(op, target, { here, there, ops });

        return op.do === "redact"
          ? side.service.redactMessage(author, target.id)
          : side.service.editMessage(author, target.id, [textPart(`${target.label} v${(edits += 1)}`)]);
      }
      case "moderate": {
        const target = pick(
          here.filter(({ origin }) => origin !== op.on),
          op.which,
        );

        if (target === undefined) {
          return undefined;
        }

        reportChange(op, target, { here, there, ops });

        return side.service.redactMessage(side.principals.admin, target.id);
      }
      case "flush": {
        const { fates } = sides[peerOf(op.on)];

        fates.splice(0, fates.length, ...op.link);
        await side.hosts[op.host].flush();

        const used = op.link.slice(0, op.link.length - fates.length);

        const hosts = ops.flatMap((other) =>
          other.do === "flush" && other.on === op.on ? [other.host] : [],
        );

        if (new Set(hosts).size === 2 && here.some(({ origin }) => origin === op.on)) {
          observe("reach", STATES.twoHosts);
        }

        if (used.includes("busy")) {
          observe("reach", STATES.busy);
        }

        if (used.includes("request lost")) {
          observe("reach", STATES.requestLost);
        }

        return undefined;
      }
    }
  };

  for (const ops of rounds) {
    const seen = {
      acme: await look(sides.acme, labels),
      globex: await look(sides.globex, labels),
    };

    await Promise.all(
      ops.map(async (op) => {
        try {
          await run(op, seen, ops);
        } catch (error) {
          // An edit can lose to a redaction of the same message in its round.
          if (!(error instanceof ValidationError && error.message.includes("can't be edited"))) {
            throw error;
          }
        }
      }),
    );
  }

  // The link works from here on.
  for (const { fates } of Object.values(sides)) {
    fates.splice(0);
  }

  for (let attempt = 0; attempt < 3; attempt += 1) {
    await sides.acme.hosts[0].flush();
    await sides.globex.hosts[0].flush();
  }

  const statuses = [
    ...(await sides.acme.hosts[0].status()),
    ...(await sides.globex.hosts[0].status()),
  ];

  observe(
    "links",
    statuses.map(({ pendingStreams, rejectedMessages }) => ({ pendingStreams, rejectedMessages })),
  );

  const views = { acme: await look(sides.acme, labels), globex: await look(sides.globex, labels) };

  for (const side of Object.values(sides)) {
    const redactedAtOrigin = views[peerOf(side.name)]
      .filter(({ origin, text }) => origin !== side.name && text === null)
      .map(({ label }) => label);

    // Two outcomes depend on who wins a race, and the law allows both: whether a redacted message
    // left an empty copy, and where copies land between the side's own messages.
    observe(
      side.name,
      views[side.name]
        .filter(({ label, text }) => text !== null || !redactedAtOrigin.includes(label))
        .toSorted((a, b) => a.origin.localeCompare(b.origin))
        .map(({ id: _, ...message }) => message),
    );

    await Promise.all(side.hosts.map(async (host) => host.stop()));
    side.shares.delete(id);
  }

  const replies = views.acme.filter(({ under }) => under !== null);

  if (replies.some(({ under, origin }) =>
    replies.some((other) => other.under === under && other.origin !== origin))) {
    observe("reach", STATES.bothReply);
  }
};

// ---------------------------------------------------------------------------
// Checker
// ---------------------------------------------------------------------------

const decodeSeen = Schema.decodeUnknownSync(Schema.Array(SeenSchema));

const at = (trace: readonly Observation[], checkpoint: string): unknown =>
  trace.find((observation) => observation.checkpoint === checkpoint)?.value;

const checkCopies = (origin: SideName, own: readonly Seen[], peer: readonly Seen[]): Verdict => {
  const peerName = peerOf(origin);
  const mine = own.filter((message) => message.origin === origin);
  const copies = peer.filter((message) => message.origin === origin);
  const unique = new Map(copies.map((copy) => [copy.label, copy]));

  if (unique.size !== copies.length) {
    return violation(peerName, "the peer has two copies of a message", LAW, {
      actual: copies,
      expected: mine,
    });
  }

  for (const message of mine) {
    const copy = unique.get(message.label);
    const parent = own.find(({ label }) => label === message.under);
    // A redacted copy of the parent isn't in the trace.
    const isHeldBack = message.under !== null && (parent === undefined || parent.text === null);

    const fail = (detail: string): Verdict =>
      violation(peerName, detail, LAW, { actual: copy ?? null, expected: message });

    if (copy === undefined) {
      if (message.text !== null && !isHeldBack) {
        return fail("the peer never got a message");
      }

      continue;
    }

    if (copy.under !== message.under || copy.by !== `${message.by} (${origin})`) {
      return fail("the copy has another author or parent");
    }

    if (copy.text !== null && (message.text === null || (copy.text !== message.text && !isHeldBack))) {
      return fail("the copy isn't the latest version");
    }
  }

  return pass;
};

const checkOrder = (origin: SideName, own: readonly Seen[], peer: readonly Seen[]): Verdict => {
  const streams = Map.groupBy(
    own.filter((message) => message.origin === origin),
    ({ stream }) => stream,
  );

  for (const messages of streams.values()) {
    const labels = messages.map(({ label }) => label);
    const copied = peer.map(({ label }) => label).filter((label) => labels.includes(label));
    const owed = labels.filter((label) => copied.includes(label));

    if (JSON.stringify(copied) !== JSON.stringify(owed)) {
      return violation(peerOf(origin), "the copies are out of order", LAW, {
        actual: copied,
        expected: owed,
      });
    }
  }

  return pass;
};

const check = (_: History, trace: readonly Observation[]): Verdict => {
  const seen = { acme: decodeSeen(at(trace, "acme")), globex: decodeSeen(at(trace, "globex")) };

  const verdicts = [
    checkCopies("acme", seen.acme, seen.globex),
    checkCopies("globex", seen.globex, seen.acme),
    checkOrder("acme", seen.acme, seen.globex),
    checkOrder("globex", seen.globex, seen.acme),
  ];

  const stranger = [...seen.acme, ...seen.globex].find(({ label }) => label.startsWith("unknown"));

  if (stranger !== undefined) {
    return violation("acme", "a side has a message that nobody posted", LAW, {
      actual: stranger,
      expected: null,
    });
  }

  const idle = [
    { pendingStreams: 0, rejectedMessages: 0 },
    { pendingStreams: 0, rejectedMessages: 0 },
  ];

  if (JSON.stringify(at(trace, "links")) !== JSON.stringify(idle)) {
    verdicts.push(
      violation("links", "a side still waits, or refused a message", LAW, {
        actual: at(trace, "links"),
        expected: idle,
      }),
    );
  }

  return verdicts.find(({ kind }) => kind !== "pass") ?? pass;
};

const post = (on: SideName, under: number | null = null): Op => ({ do: "post", on, by: "member", under });
const flush = (on: SideName, ...link: Fate[]): Op => ({ do: "flush", on, host: 0, link });
const edit = (on: SideName, which = 0): Op => ({ do: "edit", on, which });
const redact = (on: SideName, which = 0): Op => ({ do: "redact", on, which });

const constructed = [
  {
    enters: STATES.busy,
    rounds: [[post("acme"), post("acme")], [flush("acme", "busy")], [flush("acme", "ok", "busy")]],
  },
  {
    enters: STATES.requestLost,
    rounds: [[post("acme"), post("globex")], [flush("acme", "request lost")], [post("acme")]],
  },
  {
    enters: STATES.changedUnheard,
    rounds: [
      [post("acme"), post("globex")],
      [flush("acme", "answer lost"), flush("globex", "answer lost")],
      [edit("acme"), redact("globex")],
    ],
  },
  {
    enters: STATES.changedDuringSend,
    rounds: [
      [post("acme"), post("globex")],
      [flush("acme"), edit("acme"), flush("globex"), redact("globex")],
    ],
  },
  {
    enters: STATES.twoHosts,
    rounds: [
      [post("acme"), post("acme"), post("globex")],
      [flush("acme", "ok", "answer lost"), { do: "flush", on: "acme", host: 1, link: [] }, edit("acme"), post("acme")],
    ],
  },
  {
    enters: STATES.bothReply,
    rounds: [[post("acme")], [flush("acme")], [post("acme", 0), post("globex", 0)], [post("globex", 0)]],
  },
  {
    enters: STATES.parentGone,
    rounds: [[post("acme")], [flush("acme")], [post("acme", 0)], [redact("acme"), flush("acme")]],
  },
  {
    enters: STATES.moderated,
    rounds: [
      [post("acme")],
      [flush("acme")],
      [{ do: "moderate", on: "globex", which: 0 }],
      [edit("acme"), post("globex", 0)],
    ],
  },
] as const satisfies readonly { readonly enters: string; readonly rounds: History["rounds"] }[];

const corrupt =
  (side: SideName, change: (seen: readonly Seen[]) => readonly Seen[]) =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) =>
      observation.checkpoint === side
        ? { ...observation, value: change(decodeSeen(observation.value)) }
        : observation,
    );

oracleProperty({
  id: LAW,
  law: {
    statement:
      "Once the link works, the peer has one copy of every message whose own content and parent weren't redacted, in its latest version, by the same author, under the same parent and in the same order, and no content that was redacted.",
    authority:
      "website/docs/plugins/streams-and-integrations.mdx (connect: delivered in order and retried until the peer accepts; edits and redactions change the peer's copy too)",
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
    constructed: constructed.map(({ enters, rounds }) => ({
      name: enters,
      enters: [enters],
      build: (): History => ({ rounds }),
    })),
    bases: 1,
  },
  model: () => null,
  driver: drive,
  check,
  calibrations: [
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
      difference: "isn't the latest version",
      history: { constructed: STATES.changedUnheard },
      corrupt: corrupt("globex", (seen) =>
        seen.map((message) => (message.origin === "acme" ? { ...message, text: message.label } : message)),
      ),
    },
    {
      name: "rejects content that was redacted",
      law: LAW,
      difference: "isn't the latest version",
      history: { constructed: STATES.busy },
      corrupt: corrupt("acme", (seen) => seen.map((message) => ({ ...message, text: null }))),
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
