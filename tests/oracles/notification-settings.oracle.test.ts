/**
 * Which setting decides, checked in every place that reads one.
 *
 * ```ts
 * await service.setDefaultNotificationLevel(admin, { level: "none", streamId: thread })
 * await service.setNotificationLevel(agent, { level: "mentions" })
 * // An own setting goes before a default, however narrow the default is.
 * await service.getNotificationLevel(agent, thread) // → mentions
 * ```
 *
 * The model walks a list of scopes from the narrowest to the widest, and never sorts rows as the
 * SQL does. The level of an actor in a stream, the actors an event notifies, the unread messages,
 * the replay and the event feed have to agree with it, and each other, after every history.
 *
 * Histories change settings, who is a member of the private channel, and who a message mentions.
 */
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Effect, Predicate } from "effect";
import type { Arbitrary } from "fast-check";
import { array, constant, constantFrom, oneof, record } from "fast-check";
import { afterAll, describe } from "vitest";
import { EventFeedService } from "../../src/core/event-feed.js";
import { PermissionError } from "../../src/types.js";
import type { DomainEvent, NotificationLevel, Principal } from "../../src/types.js";
import { bootstrapOrg, createServiceHarness, principalFor } from "../helpers/harness.js";

const LAW = "ml-notification-settings";

const streams = ["open", "openThread", "secret", "secretThread"] as const;
const actors = ["human", "agent"] as const;

type StreamName = (typeof streams)[number];
type ActorName = (typeof actors)[number];

const channelOf = { open: "open", openThread: "open", secret: "secret", secretThread: "secret" } as const;

type Step =
  | {
      kind: "own";
      actor: ActorName;
      scope: "org" | StreamName;
      level: NotificationLevel | null;
    }
  | {
      kind: "default";
      actorType: ActorName | null;
      scope: "org" | StreamName;
      level: NotificationLevel | null;
    }
  | { kind: "join"; actor: ActorName }
  | { kind: "leave"; actor: ActorName }
  | { kind: "post"; stream: StreamName; mentions: ActorName[] };

const scope = constantFrom("org" as const, ...streams);
const level = constantFrom("all" as const, "mentions" as const, "none" as const, null);
const actor = constantFrom(...actors);

const step: Arbitrary<Step> = oneof(
  { weight: 3, arbitrary: record({ kind: constant("own" as const), actor, scope, level }) },
  {
    weight: 3,
    arbitrary: record({
      kind: constant("default" as const),
      actorType: constantFrom(...actors, null),
      scope,
      level,
    }),
  },
  record({ kind: constant("join" as const), actor }),
  record({ kind: constant("leave" as const), actor }),
  {
    weight: 2,
    arbitrary: record({
      kind: constant("post" as const),
      stream: constantFrom(...streams),
      mentions: array(actor, { maxLength: 2 }),
    }),
  },
);

const arbitrary = array(step, { minLength: 1, maxLength: 14 });

type View = {
  readonly level: NotificationLevel | "denied";
  /** The positions of the messages that notify, in the order of the stream. */
  readonly notified: readonly number[];
};

type Views = Record<string, View>;

const cell = (actorName: ActorName, stream: StreamName): string => `${actorName} in ${stream}`;

/** A message can only mention who can read its stream. */
const mentionable = (
  { stream, mentions }: Extract<Step, { kind: "post" }>,
  members: ReadonlySet<ActorName>,
): readonly ActorName[] =>
  channelOf[stream] === "open" ? mentions : mentions.filter((name) => members.has(name));

const model = (steps: readonly Step[]): Views => {
  const settings = new Map<string, NotificationLevel>();
  const members = new Set<ActorName>();
  const posts: { stream: StreamName; mentions: readonly ActorName[] }[] = [];

  for (const action of steps) {
    if (action.kind === "join") {
      members.add(action.actor);
    } else if (action.kind === "leave") {
      members.delete(action.actor);
    } else if (action.kind === "post") {
      posts.push({ stream: action.stream, mentions: mentionable(action, members) });
    } else {
      // An actor can't set its level where it can't read.
      const refused =
        action.kind === "own" &&
        action.scope !== "org" &&
        channelOf[action.scope] === "secret" &&
        !members.has(action.actor);

      const key =
        action.kind === "own"
          ? `own ${action.actor} ${action.scope}`
          : `default ${action.actorType ?? "any"} ${action.scope}`;

      if (!refused && action.level === null) {
        settings.delete(key);
      } else if (!refused && action.level !== null) {
        settings.set(key, action.level);
      }
    }
  }

  const decide = (name: ActorName, stream: StreamName): NotificationLevel => {
    const scopes = [stream, channelOf[stream], "org"];

    const keys = [
      ...scopes.map((at) => `own ${name} ${at}`),
      ...scopes.flatMap((at) => [`default ${name} ${at}`, `default any ${at}`]),
    ];

    return keys.map((key) => settings.get(key)).find((found) => found !== undefined) ?? "all";
  };

  return Object.fromEntries(
    actors.flatMap((name) =>
      streams.map((stream): [string, View] => {
        if (channelOf[stream] === "secret" && !members.has(name)) {
          return [cell(name, stream), { level: "denied", notified: [] }];
        }

        const decided = decide(name, stream);

        const notified = posts
          .filter((post) => post.stream === stream)
          .flatMap(({ mentions }, index) =>
            decided === "all" || (decided === "mentions" && mentions.includes(name)) ? [index] : [],
          );

        return [cell(name, stream), { level: decided, notified }];
      }),
    ),
  );
};

const harness = createServiceHarness();

afterAll(async () => {
  await (await harness).close();
});

const checkpoints = ["event", "feed", "replay", "unread"] as const;

type Checkpoint = (typeof checkpoints)[number];
type Observe = (checkpoint: string, value: unknown) => void;

const reachedStates = (steps: readonly Step[]): string[] => {
  const own = steps.filter((action) => action.kind === "own" && action.level !== null);
  const defaults = steps.filter((action) => action.kind === "default" && action.level !== null);

  return [
    ...(own.length > 0 && defaults.length > 0 ? ["own setting and default"] : []),
    ...(defaults.some((action) => action.kind === "default" && action.actorType !== null)
      ? ["default for a type"]
      : []),
    ...(steps.some((action) => action.kind === "leave") ? ["membership ends"] : []),
  ];
};

/** The replay and the feed refuse a stream that the actor can't read. The others find nothing. */
const readOrRefused = async (
  checkpoint: Checkpoint,
  known: View["level"],
  seqs: Promise<readonly number[]>,
): Promise<readonly number[]> => {
  if (known !== "denied" || checkpoint === "event" || checkpoint === "unread") {
    return seqs;
  }

  return seqs.then(
    () => {
      throw new Error(`the ${checkpoint} answered an actor that can't read the stream`);
    },
    (error: unknown) => {
      if (error instanceof PermissionError) {
        return [];
      }

      throw error;
    },
  );
};

const drive = async (steps: readonly Step[], observe: Observe): Promise<void> => {
  const { service, bus } = await harness;
  const { orgId, admin } = await bootstrapOrg(service);

  admin.scopes.push("notification:admin");

  const principals: Record<ActorName, Principal> = {
    human: await principalFor(service, orgId, "human", "human"),
    agent: await principalFor(service, orgId, "agent", "agent"),
  };

  let keys = 0;

  const post = async (streamId: string, thread: boolean, mentions: readonly ActorName[]) => {
    keys += 1;

    const result = await service.appendMessage(admin, {
      streamId,
      streamType: thread ? "thread" : "channel",
      parts: [
        { type: "text", payload: { text: "Hi" } },
        ...mentions.map((name) => ({
          type: "mention" as const,
          payload: { actorId: principals[name].actorId },
        })),
      ],
      idempotencyKey: String(keys),
    });

    if ("denied" in result && result.denied) {
      throw new Error("the admin may post everywhere");
    }

    return result;
  };

  const open = await service.createChannel(admin, "open", "public");
  const secret = await service.createChannel(admin, "secret", "private");
  const roots = { open: await post(open, false, []), secret: await post(secret, false, []) };

  const ids: Record<StreamName, string> = {
    open,
    secret,
    openThread: await service.createThread(admin, open, roots.open.messageId, "public"),
    secretThread: await service.createThread(admin, secret, roots.secret.messageId, "private"),
  };

  const readFeed = async (principal: Principal, streamId?: string, after: string | null = null) =>
    service.runEffect(
      Effect.flatMap(EventFeedService, (feed) =>
        feed.readMessages({
          principal,
          eventType: "message.appended",
          streamId,
          notificationLevel: undefined,
          includeOwn: false,
          after,
          limit: 100,
        }),
      ),
    );

  const { cursor } = await readFeed(admin);
  const appended: DomainEvent[] = [];

  const stopListening = bus.subscribe(
    (event) => {
      if (event.type === "message.appended") {
        appended.push(event);
      }
    },
    { orgId },
  );

  const members = new Set<ActorName>();

  for (const action of steps) {
    if (action.kind === "join") {
      members.add(action.actor);
      await service.addChannelMember(admin, secret, principals[action.actor].actorId);
    } else if (action.kind === "leave") {
      members.delete(action.actor);
      await service.removeChannelMember(admin, secret, principals[action.actor].actorId);
    } else if (action.kind === "post") {
      await post(
        ids[action.stream],
        action.stream.endsWith("Thread"),
        mentionable(action, members),
      );
    } else {
      const input = {
        level: action.level,
        streamId: action.scope === "org" ? undefined : ids[action.scope],
      };

      if (action.kind === "own") {
        await service.setNotificationLevel(principals[action.actor], input).catch((error) => {
          // The actor can't read the stream, which the model knows about.
          if (!(error instanceof PermissionError)) {
            throw error;
          }
        });
      } else {
        await service.setDefaultNotificationLevel(admin, {
          ...input,
          actorType: action.actorType ?? undefined,
        });
      }
    }
  }

  stopListening();

  const posted = Map.groupBy(appended, (event) => event.streamId);

  /** The index of each message among those the history posted in its stream, not the first ones. */
  const indexes = (stream: StreamName, seqs: readonly number[]): number[] => {
    const known = (posted.get(ids[stream]) ?? []).map(({ streamSeq }) => streamSeq);

    return seqs.map((seq) => known.indexOf(seq)).filter((index) => index !== -1);
  };

  const levels = new Map<string, View["level"]>();

  const observeViews = async (
    checkpoint: Checkpoint,
    seqsOf: (name: ActorName, stream: StreamName) => Promise<readonly number[]>,
  ): Promise<void> => {
    const entries: [string, View][] = [];

    for (const name of actors) {
      for (const stream of streams) {
        const key = cell(name, stream);
        const known = levels.get(key);

        if (known === undefined) {
          throw new Error(`no level for ${key}`);
        }

        entries.push([
          key,
          {
            level: known,
            notified: indexes(stream, await readOrRefused(checkpoint, known, seqsOf(name, stream))),
          },
        ]);
      }
    }

    observe(checkpoint, Object.fromEntries(entries));
  };

  for (const name of actors) {
    for (const stream of streams) {
      levels.set(
        cell(name, stream),
        await service.getNotificationLevel(principals[name], ids[stream]).then(
          (found) => found.level,
          () => "denied" as const,
        ),
      );
    }
  }

  await observeViews("event", async (name, stream) => {
    const events = posted.get(ids[stream]) ?? [];

    const verdicts = await Promise.all(
      events.map((event) => service.listNotifiedActors(event)),
    );

    return events.flatMap((event, index) =>
      verdicts[index]?.includes(principals[name].actorId) === true && event.streamSeq !== null
        ? [event.streamSeq]
        : [],
    );
  });

  await observeViews("unread", async (name, stream) => {
    const { messages } = await service.queryMessages(principals[name], {
      streamIds: [ids[stream]],
      unread: "seen",
      limit: 100,
    });

    return messages.map((message) => message.streamSeq);
  });

  await observeViews("replay", async (name, stream) => {
    const { events } = await service.replayNotified(principals[name], ids[stream]);

    return events.flatMap(({ type, streamSeq }) =>
      type === "message.appended" && streamSeq !== null ? [streamSeq] : [],
    );
  });

  await observeViews("feed", async (name, stream) => {
    const { events } = await readFeed(principals[name], ids[stream], cursor);

    return events.flatMap(({ data }) =>
      data.streamId === ids[stream] ? [data.streamSeq] : [],
    );
  });

  for (const state of reachedStates(steps)) {
    observe("reach", state);
  }
};

const constructed = [
  {
    name: "an own setting for the org goes before a default for the thread",
    enters: ["own setting and default"],
    build: (): Step[] => [
      { kind: "default", actorType: null, scope: "openThread", level: "none" },
      { kind: "own", actor: "agent", scope: "org", level: "mentions" },
      { kind: "post", stream: "openThread", mentions: ["agent", "agent"] },
      { kind: "post", stream: "openThread", mentions: [] },
    ],
  },
  {
    name: "a default for a type goes before one for every type, and only in its own scope",
    enters: ["default for a type"],
    build: (): Step[] => [
      { kind: "default", actorType: "agent", scope: "org", level: "none" },
      { kind: "default", actorType: null, scope: "open", level: "mentions" },
      { kind: "default", actorType: "human", scope: "open", level: "all" },
      { kind: "post", stream: "open", mentions: ["agent"] },
      { kind: "post", stream: "openThread", mentions: [] },
    ],
  },
  {
    name: "a setting outlives the membership, and says nothing without it",
    enters: ["membership ends"],
    build: (): Step[] => [
      { kind: "own", actor: "human", scope: "secret", level: "none" },
      { kind: "join", actor: "human" },
      { kind: "join", actor: "agent" },
      { kind: "own", actor: "human", scope: "secretThread", level: "mentions" },
      { kind: "post", stream: "secretThread", mentions: ["human"] },
      { kind: "leave", actor: "agent" },
      { kind: "leave", actor: "human" },
      { kind: "join", actor: "human" },
    ],
  },
];

describe("notification settings", () => {
  oracleProperty({
    id: LAW,
    law: {
      statement:
        "An actor's own setting goes before a default, then a thread before its channel and the org, then a default for its type before one for every type. Event delivery, unread messages, the replay and the event feed follow that level, for the streams the actor can read.",
      authority: "website/docs/concepts/notifications.mdx, docs/spec/http-api.md (Notifications)",
      limits:
        "One public and one private channel with a thread each, one human and one agent, new messages only.",
    },
    owns: [
      "src/core/notifications-sql.ts#decidingSettingSql",
      "src/core/notifications-sql.ts#buildNotifiedActorsSql",
      "src/core/notifications.ts#readEffectiveLevel",
      "src/core/notifications-match.ts#matchesLevel",
      "src/core/messages-query-sql.ts#buildLeveledStreamsCte",
    ],
    histories: {
      arbitrary,
      runs: 25,
      fixedSeeds: [7, 2026],
      states: constructed.flatMap(({ enters }) => enters),
      constructed,
      bases: 1,
    },
    model,
    driver: drive,
    check: (_steps, trace, expected) =>
      checkpoints
        .map((checkpoint) =>
          differs(
            checkpoint,
            LAW,
            trace.find((item) => item.checkpoint === checkpoint)?.value,
            expected,
          ),
        )
        .find((difference) => difference !== undefined) ?? pass,
    calibrations: [
      {
        name: "rejects a narrow default that goes before the actor's own setting",
        law: LAW,
        history: { constructed: "an own setting for the org goes before a default for the thread" },
        corrupt: (trace: readonly Observation[]) =>
          trace.map((item) =>
            item.checkpoint === "event" && Predicate.isObject(item.value)
              ? {
                  ...item,
                  value: {
                    ...item.value,
                    [cell("agent", "openThread")]: { level: "none", notified: [] },
                  },
                }
              : item,
          ),
      },
    ],
  });
});
