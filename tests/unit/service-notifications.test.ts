import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { NotFoundError, PermissionError, ValidationError } from "../../src/types.js";
import type { DomainEvent, MessagePart, NotificationLevel, Principal } from "../../src/types.js";
import { bootstrapOrg, createServiceHarness, principalFor } from "../helpers/harness.js";

let harness: Awaited<ReturnType<typeof createServiceHarness>>;
let orgId: string;
let admin: Principal;
let alice: Principal;
let bot: Principal;

let keys = 0;

/** What the bus published, without the settings of the setup. */
const recordEvents = (): DomainEvent[] => {
  const events: DomainEvent[] = [];

  harness.bus.subscribe((event) => {
    events.push(event);
  });

  return events;
};

const text = (value: string): MessagePart => ({ type: "text", payload: { text: value } });
const mention = ({ actorId }: Principal): MessagePart => ({
  type: "mention",
  payload: { actorId },
});

const post = async (
  streamId: string,
  parts: MessagePart[] = [text("Hi")],
  streamType: "channel" | "thread" = "channel",
): Promise<string> => {
  keys += 1;

  const result = await harness.service.appendMessage(admin, {
    streamId,
    streamType,
    parts,
    idempotencyKey: `key-${keys}`,
  });

  if ("denied" in result && result.denied) {
    throw new Error("unexpected denial");
  }

  return result.messageId;
};

const threadIn = async (
  channelId: string,
  visibility: "private" | "public" = "public",
  level?: NotificationLevel,
): Promise<string> =>
  harness.service.createThread(admin, channelId, await post(channelId), visibility, level);

const levelOf = async (principal: Principal, streamId: string): Promise<NotificationLevel> =>
  (await harness.service.getNotificationLevel(principal, streamId)).level;

const unreadIn = async (principal: Principal): Promise<Record<string, number>> => {
  const { streams } = await harness.service.getUnreadSummary(principal, {});

  return Object.fromEntries(streams.map((stream) => [stream.streamId, stream.unreadCount]));
};

beforeEach(async () => {
  harness = await createServiceHarness();
  ({ orgId, admin } = await bootstrapOrg(harness.service));
  admin.scopes.push("notification:admin", "org:admin");
  alice = await principalFor(harness.service, orgId, "alice");
  bot = await principalFor(harness.service, orgId, "bot", "agent");
});

afterEach(async () => {
  await harness.close();
});

describe("the level that applies", () => {
  test("is all without any setting", async () => {
    const channelId = await harness.service.createChannel(admin, "general", "public");

    await expect(harness.service.getNotificationLevel(alice, channelId)).resolves.toStrictEqual({
      level: "all",
      source: null,
    });
  });

  test("comes from the narrowest setting of the actor, then from the narrowest default", async () => {
    const { service } = harness;
    const channelId = await service.createChannel(admin, "general", "public");
    const threadId = await threadIn(channelId);

    const source = async (principal: Principal) =>
      (await service.getNotificationLevel(principal, threadId)).source;

    // Widest first, so that each step has to win over all the ones before it.
    await service.setDefaultNotificationLevel(admin, { level: "none" });
    await expect(source(bot)).resolves.toStrictEqual({
      type: "default",
      streamId: null,
      actorType: null,
    });

    await service.setDefaultNotificationLevel(admin, { level: "mentions", actorType: "agent" });
    await expect(source(bot)).resolves.toStrictEqual({
      type: "default",
      streamId: null,
      actorType: "agent",
    });
    await expect(levelOf(alice, threadId)).resolves.toBe("none");

    for (const streamId of [channelId, threadId]) {
      await service.setDefaultNotificationLevel(admin, { level: "all", streamId });
      await expect(source(bot)).resolves.toStrictEqual({
        type: "default",
        streamId,
        actorType: null,
      });

      await service.setDefaultNotificationLevel(admin, {
        level: "none",
        streamId,
        actorType: "agent",
      });
      await expect(source(bot)).resolves.toStrictEqual({
        type: "default",
        streamId,
        actorType: "agent",
      });
      await expect(source(alice)).resolves.toMatchObject({ streamId, actorType: null });
    }

    for (const streamId of [undefined, channelId, threadId]) {
      await service.setNotificationLevel(bot, { level: "mentions", streamId });
      await expect(service.getNotificationLevel(bot, threadId)).resolves.toStrictEqual({
        level: "mentions",
        source: { type: "setting", streamId: streamId ?? null, actorType: null },
      });
    }

    await expect(source(alice)).resolves.toMatchObject({ type: "default" });
  });

  test("falls back when a setting is removed", async () => {
    const { service } = harness;
    const channelId = await service.createChannel(admin, "log", "public", "none");

    await service.setNotificationLevel(alice, { level: "all", streamId: channelId });
    await expect(levelOf(alice, channelId)).resolves.toBe("all");

    await service.setNotificationLevel(alice, { level: null, streamId: channelId });
    await expect(levelOf(alice, channelId)).resolves.toBe("none");

    await service.setDefaultNotificationLevel(admin, { level: null, streamId: channelId });
    await expect(levelOf(alice, channelId)).resolves.toBe("all");
  });

  test("needs access to the stream", async () => {
    const { service } = harness;
    const channelId = await service.createChannel(admin, "secret", "private");
    const other = await bootstrapOrg(service, "Other");

    await expect(service.getNotificationLevel(alice, channelId)).rejects.toThrow(PermissionError);
    await expect(service.getNotificationLevel(other.admin, channelId)).rejects.toThrow(
      PermissionError,
    );
    await expect(service.getNotificationLevel(alice, "missing")).rejects.toThrow(NotFoundError);
  });
});

describe("a channel or thread created with a level", () => {
  test("has it from its first event, and shows it in the lists", async () => {
    const { service } = harness;
    const log = await service.createChannel(admin, "log", "public", "none");
    const open = await service.createChannel(admin, "open", "public");
    const quiet = await threadIn(open, "public", "mentions");
    const loud = await threadIn(open);

    await expect(service.listChannels(alice)).resolves.toMatchObject(
      expect.arrayContaining([
        expect.objectContaining({ id: log, notificationLevel: "none" }),
        expect.objectContaining({ id: open, notificationLevel: null }),
      ]),
    );

    const threads = await service.listThreads(alice, open);

    expect(
      Object.fromEntries(threads.map((thread) => [thread.id, thread.notificationLevel])),
    ).toStrictEqual({ [quiet]: "mentions", [loud]: null });
  });

  test("needs no more than the right to create it", async () => {
    const creator = await principalFor(harness.service, orgId, "creator", "agent", [
      "channel:create",
    ]);
    const channelId = await harness.service.createChannel(creator, "log", "public", "none");

    await expect(levelOf(alice, channelId)).resolves.toBe("none");
  });

  test("refuses an unknown level, and creates nothing", async () => {
    await expect(
      // @ts-expect-error deliberate invalid
      harness.service.createChannel(admin, "log", "public", "loud"),
    ).rejects.toThrow(ValidationError);
    await expect(harness.service.listChannels(admin)).resolves.toStrictEqual([]);
  });
});

describe("who may set what", () => {
  test("an actor sets its own level only where it can read", async () => {
    const { service } = harness;
    const secret = await service.createChannel(admin, "secret", "private");
    const hidden = await threadIn(secret, "private");

    for (const streamId of [secret, hidden]) {
      await expect(
        service.setNotificationLevel(alice, { level: "all", streamId }),
      ).rejects.toThrow(PermissionError);
    }

    await expect(
      service.setNotificationLevel(alice, { level: "all", streamId: "missing" }),
    ).rejects.toThrow(NotFoundError);
    await expect(
      service.setNotificationLevel({ ...alice, orgId: "elsewhere" }, { level: "all" }),
    ).rejects.toThrow(PermissionError);

    // @ts-expect-error deliberate invalid
    await expect(service.setNotificationLevel(alice, { level: "loud" })).rejects.toThrow(
      ValidationError,
    );
  });

  test("the default of the org takes notification:admin", async () => {
    const { service } = harness;

    await expect(
      service.setDefaultNotificationLevel(alice, { level: "none" }),
    ).rejects.toThrow(PermissionError);

    const channelAdmin = await principalFor(service, orgId, "channel admin", "human", [
      "channel:admin",
    ]);

    await expect(
      service.setDefaultNotificationLevel(channelAdmin, { level: "none" }),
    ).rejects.toThrow(PermissionError);

    await service.setDefaultNotificationLevel(admin, { level: "none" });

    await expect(
      // @ts-expect-error deliberate invalid
      service.setDefaultNotificationLevel(admin, { level: "all", actorType: "robot" }),
    ).rejects.toThrow(ValidationError);
  });

  test("the default of a stream takes its creator, channel:admin or notification:admin", async () => {
    const { service } = harness;
    const creator = await principalFor(service, orgId, "creator", "human", [
      "channel:create",
      "thread:create",
      "message:append",
    ]);
    const channelId = await service.createChannel(admin, "general", "public");
    const threadId = await service.createThread(
      creator,
      channelId,
      await post(channelId),
      "public",
    );
    const own = await service.createChannel(creator, "own", "public");

    await service.setDefaultNotificationLevel(creator, { level: "none", streamId: threadId });
    await service.setDefaultNotificationLevel(creator, { level: "none", streamId: own });
    await expect(
      service.setDefaultNotificationLevel(creator, { level: "none", streamId: channelId }),
    ).rejects.toThrow(PermissionError);

    for (const scope of ["channel:admin", "notification:admin"]) {
      const other = await principalFor(service, orgId, scope, "agent", [scope]);

      for (const [streamId, level] of [
        [channelId, "mentions"],
        [threadId, "all"],
      ] as const) {
        await service.setDefaultNotificationLevel(other, { level, streamId });
        await expect(levelOf(alice, streamId)).resolves.toBe(level);
        await service.setDefaultNotificationLevel(other, { level: null, streamId });
      }
    }

    // Whoever creates a channel decides about the threads others start in it.
    const { actorId: creatorId } = creator;
    await service.addChannelMember(admin, own, admin.actorId);
    const foreign = await service.createThread(admin, own, await post(own), "public");
    await service.setDefaultNotificationLevel(
      { ...creator, actorId: creatorId, scopes: [] },
      { level: "mentions", streamId: foreign },
    );
    await expect(levelOf(alice, foreign)).resolves.toBe("mentions");
  });

  test("a creator who lost access needs a grant like everybody else", async () => {
    const { service } = harness;
    const channelId = await service.createChannel(admin, "secret", "private");

    await service.addChannelMember(admin, channelId, alice.actorId);

    const parent = await service.appendMessage(admin, {
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "Topic" } }],
      idempotencyKey: "topic",
    });

    if (!("messageId" in parent)) {
      throw new Error("the append was denied");
    }

    const author = { ...alice, scopes: ["thread:create"] };
    const threadId = await service.createThread(author, channelId, parent.messageId, "private");

    await service.setDefaultNotificationLevel(alice, { level: "mentions", streamId: threadId });
    await service.removeChannelMember(admin, channelId, alice.actorId);
    await expect(
      service.setDefaultNotificationLevel(alice, { level: "none", streamId: threadId }),
    ).rejects.toThrow(PermissionError);
    await expect(levelOf(admin, threadId)).resolves.toBe("mentions");
  });

  test("the default of a stream of another org, or of none, is refused", async () => {
    const { service } = harness;
    const other = await bootstrapOrg(service, "Other");
    const theirs = await service.createChannel(other.admin, "theirs", "public");

    await expect(
      service.setDefaultNotificationLevel(admin, { level: "none", streamId: theirs }),
    ).rejects.toThrow(PermissionError);
    await expect(
      service.setDefaultNotificationLevel(admin, { level: "none", streamId: "missing" }),
    ).rejects.toThrow(NotFoundError);
  });

  test("a one-time grant is used up by one change, and kept by a refused one", async () => {
    const { service } = harness;
    const channelId = await service.createChannel(admin, "general", "public");

    await service.createGrant(
      admin,
      bot.actorId,
      "org",
      orgId,
      "notification:admin",
      null,
      {},
      1,
    );
    await expect(
      service.setDefaultNotificationLevel(bot, { level: "none", streamId: "missing" }),
    ).rejects.toThrow(NotFoundError);

    await service.setDefaultNotificationLevel(bot, { level: "none", streamId: channelId });
    await expect(levelOf(alice, channelId)).resolves.toBe("none");
    await expect(
      service.setDefaultNotificationLevel(bot, { level: "all", streamId: channelId }),
    ).rejects.toThrow(PermissionError);
    await expect(levelOf(alice, channelId)).resolves.toBe("none");
  });
});

describe("what a setting has to say", () => {
  test("a misspelled or missing field changes nothing", async () => {
    const { service } = harness;
    const channelId = await service.createChannel(admin, "general", "public");
    const events = recordEvents();
    const misspelled = { level: "none" as const, streamID: channelId };
    const empty: { level: null } = JSON.parse("{}");

    for (const input of [misspelled, empty]) {
      await expect(service.setNotificationLevel(alice, input)).rejects.toThrow(ValidationError);
      await expect(service.setDefaultNotificationLevel(admin, input)).rejects.toThrow(
        ValidationError,
      );
    }

    expect(events).toStrictEqual([]);
  });
});

describe("the list of settings", () => {
  test("has the caller's own, and the defaults of what it can read", async () => {
    const { service } = harness;
    const open = await service.createChannel(admin, "log", "public", "none");
    const secret = await service.createChannel(admin, "secret", "private", "mentions");

    await service.setDefaultNotificationLevel(admin, { level: "mentions", actorType: "agent" });
    await service.setNotificationLevel(admin, { level: "all", streamId: secret });
    await service.setNotificationLevel(bot, { level: "none" });
    await service.setNotificationLevel(alice, { level: "all", streamId: open });

    const updatedAt = expect.any(String);
    const updatedByActorId = admin.actorId;
    const orgDefault = {
      streamId: null,
      actorType: "agent",
      level: "mentions",
      updatedByActorId,
      updatedAt,
    };
    const openDefault = {
      streamId: open,
      actorType: null,
      level: "none",
      updatedByActorId,
      updatedAt,
    };

    await expect(service.listNotificationSettings(alice)).resolves.toStrictEqual({
      settings: [{ streamId: open, level: "all", updatedAt }],
      defaults: [orgDefault, openDefault],
    });
    await expect(service.listNotificationSettings(bot)).resolves.toStrictEqual({
      settings: [{ streamId: null, level: "none", updatedAt }],
      defaults: [orgDefault, openDefault],
    });

    const { settings, defaults } = await service.listNotificationSettings(admin);

    expect(settings).toStrictEqual([{ streamId: secret, level: "all", updatedAt }]);
    expect(defaults.map((entry) => entry.streamId)).toContain(secret);

    // A setting in a channel that the actor lost access to is gone from its list.
    await service.addChannelMember(admin, secret, alice.actorId);
    await service.setNotificationLevel(alice, { level: "none", streamId: secret });
    await service.removeChannelMember(admin, secret, alice.actorId);
    await expect(service.listNotificationSettings(alice)).resolves.toMatchObject({
      settings: [{ streamId: open }],
    });
  });
});

describe("a change of a setting", () => {
  test("is an audit event, and none when nothing changes", async () => {
    const { service } = harness;
    const channelId = await service.createChannel(admin, "general", "public");
    const events = recordEvents();

    await service.setNotificationLevel(alice, { level: "mentions" });
    await service.setNotificationLevel(alice, { level: "mentions" });
    await service.setDefaultNotificationLevel(admin, {
      level: "none",
      streamId: channelId,
      actorType: "agent",
    });
    await service.setNotificationLevel(alice, { level: null });
    await service.setNotificationLevel(alice, { level: null });

    const kind = "notification_settings.updated";

    expect(events.map(({ type, payload, streamId }) => ({ type, payload, streamId }))).toStrictEqual(
      [
        {
          kind,
          orgId,
          streamId: null,
          actorId: alice.actorId,
          actorType: null,
          level: "mentions",
          updatedByActorId: alice.actorId,
        },
        {
          kind,
          orgId,
          streamId: channelId,
          actorId: null,
          actorType: "agent",
          level: "none",
          updatedByActorId: admin.actorId,
        },
        {
          kind,
          orgId,
          streamId: null,
          actorId: alice.actorId,
          actorType: null,
          level: null,
          updatedByActorId: alice.actorId,
        },
      ].map((payload) => ({ type: "audit.logged", payload, streamId: null })),
    );
    await expect(service.verifyAuditChain(orgId)).resolves.toMatchObject({ valid: true });

    const byAdmin = await service.auditRows(orgId, { actorId: admin.actorId });

    expect(byAdmin.map(({ payload }) => payload)).toContainEqual(
      expect.objectContaining({ kind, streamId: channelId, actorId: null }),
    );
  });

  test("goes with its channel, thread or org", async () => {
    const { service, db } = harness;
    const channelId = await service.createChannel(admin, "general", "public", "none");
    const threadId = await threadIn(channelId, "public", "none");
    const kept = await service.createChannel(admin, "kept", "public", "none");

    await service.setNotificationLevel(alice, { level: "all", streamId: threadId });
    await service.setNotificationLevel(alice, { level: "all" });
    await service.deleteChannel(admin, channelId);

    const rows = async () =>
      (
        await db.query(
          "SELECT stream_id FROM notification_settings WHERE org_id=? ORDER BY stream_id",
          [orgId],
        )
      ).rows.map((row) => row.stream_id);

    await expect(rows()).resolves.toStrictEqual(["", kept]);
    await service.deleteOrg(admin, orgId);
    await expect(rows()).resolves.toStrictEqual([]);
  });
});

describe("listNotifiedActors", () => {
  test("refuses options it can't answer for", async () => {
    const { service } = harness;
    const events = recordEvents();

    await service.createChannel(admin, "general", "public");

    const [event] = events;

    for (const options of [
      { limit: -1 },
      { limit: 1.5 },
      { notificationLevel: "loud" },
      { actorIDs: [alice.actorId] },
    ]) {
      await expect(
        service.listNotifiedActors(event!, JSON.parse(JSON.stringify(options))),
      ).rejects.toThrow(ValidationError);
    }
  });

  test("has the readers whose level lets the event through", async () => {
    const { service } = harness;
    const channelId = await service.createChannel(admin, "log", "public", "none");
    const secret = await service.createChannel(admin, "secret", "private");
    const other = await bootstrapOrg(service, "Other");

    await service.setNotificationLevel(alice, { level: "all", streamId: channelId });
    await service.setNotificationLevel(bot, { level: "mentions", streamId: channelId });

    const events = recordEvents();

    await post(channelId);
    await post(channelId, [text("Look"), mention(bot)]);
    await post(secret);

    const [plain, addressed, mentioned, hidden] = events;

    const notified = async (event: DomainEvent | undefined, options?: object) => {
      if (event === undefined) {
        throw new Error("no such event");
      }

      return (await service.listNotifiedActors(event, options)).toSorted();
    };

    expect(addressed?.payload).toMatchObject({ targetActorIds: [bot.actorId] });
    expect(mentioned?.type).toBe("mention.recorded");
    await expect(notified(plain)).resolves.toStrictEqual([alice.actorId]);
    await expect(notified(addressed)).resolves.toStrictEqual(
      [alice.actorId, bot.actorId].toSorted(),
    );
    await expect(notified(mentioned)).resolves.toStrictEqual(
      [alice.actorId, bot.actorId].toSorted(),
    );
    await expect(notified(addressed, { limit: 1 })).resolves.toHaveLength(1);
    await expect(notified(addressed, { actorIds: [bot.actorId] })).resolves.toStrictEqual([
      bot.actorId,
    ]);
    await expect(notified(addressed, { actorIds: [] })).resolves.toStrictEqual([]);

    // A level of the caller replaces the settings, and gives access to nothing.
    const everybody = [admin.actorId, alice.actorId, bot.actorId].toSorted();

    await expect(notified(plain, { notificationLevel: "all" })).resolves.toStrictEqual(everybody);
    await expect(notified(plain, { notificationLevel: "none" })).resolves.toStrictEqual([]);
    await expect(notified(hidden, { notificationLevel: "all" })).resolves.toStrictEqual([
      admin.actorId,
    ]);
    expect(everybody).not.toContain(other.adminActorId);
  });

  test("is empty for an event without a stream", async () => {
    const events = recordEvents();

    await harness.service.setNotificationLevel(alice, { level: "none" });

    const [event] = events;

    expect(event?.streamId).toBeNull();
    await expect(
      harness.service.listNotifiedActors({ ...event!, streamId: null }),
    ).resolves.toStrictEqual([]);
  });
});

describe("whom a message addresses", () => {
  test("an edit names the actors of both versions, a redaction those it had", async () => {
    const { service } = harness;
    const channelId = await service.createChannel(admin, "general", "public");
    const events = recordEvents();
    const messageId = await post(channelId, [text("Hi"), mention(alice)]);

    await service.editMessage(admin, messageId, [text("Hi"), mention(bot)]);
    await service.redactMessage(admin, messageId);

    const targets = (type: string) => {
      const found = events.find((event) => event.type === type)?.payload["targetActorIds"];

      return Array.isArray(found) ? found.toSorted() : found;
    };

    expect(targets("message.appended")).toStrictEqual([alice.actorId]);
    expect(targets("message.edited")).toStrictEqual([alice.actorId, bot.actorId].toSorted());
    expect(targets("message.redacted")).toStrictEqual([bot.actorId]);
  });
});

describe("unread messages", () => {
  test("are those the level lets through", async () => {
    const { service } = harness;
    const log = await service.createChannel(admin, "log", "public", "none");
    const quiet = await service.createChannel(admin, "quiet", "public", "mentions");
    const open = await service.createChannel(admin, "open", "public");

    for (const channelId of [log, quiet, open]) {
      await post(channelId);
      await post(channelId, [text("Look"), mention(alice)]);
    }

    await expect(unreadIn(alice)).resolves.toStrictEqual({ [quiet]: 1, [open]: 2 });
    await expect(unreadIn(bot)).resolves.toStrictEqual({ [open]: 2 });

    // Opting in counts what is there already.
    await service.setNotificationLevel(alice, { level: "all", streamId: log });
    await expect(unreadIn(alice)).resolves.toStrictEqual({ [log]: 2, [quiet]: 1, [open]: 2 });

    const byLevel = async (notificationLevel: NotificationLevel) =>
      (await service.getUnreadSummary(bot, { notificationLevel })).totalUnread;

    await expect(byLevel("all")).resolves.toBe(6);
    await expect(byLevel("mentions")).resolves.toBe(0);
    await expect(byLevel("none")).resolves.toBe(0);
  });

  test("queries follow the level only when they ask for unread messages or name one", async () => {
    const { service } = harness;
    const log = await service.createChannel(admin, "log", "public", "none");

    await post(log);
    await post(log, [text("Look"), mention(alice)]);

    const count = async (options: Parameters<typeof service.queryMessages>[1]) =>
      (await service.queryMessages(alice, options)).messages.length;

    await expect(count({})).resolves.toBe(2);
    await expect(count({ unread: "seen" })).resolves.toBe(0);
    await expect(count({ unread: "seen", notificationLevel: "all" })).resolves.toBe(2);
    await expect(count({ notificationLevel: "mentions" })).resolves.toBe(1);
    await expect(
      // @ts-expect-error deliberate invalid
      count({ notificationLevel: "loud" }),
    ).rejects.toThrow(ValidationError);
  });

  test("a level never limits reading", async () => {
    const { service } = harness;
    const log = await service.createChannel(admin, "log", "public", "none");

    await post(log);
    await expect(
      service.listMessages(alice, log, { streamType: "channel" }),
    ).resolves.toHaveLength(1);
    await expect(service.subscribe(alice, log)).resolves.toHaveLength(1);
  });
});

describe("a replay of what notifies", () => {
  test("reports how far it read, events that it left out included", async () => {
    const { service } = harness;
    const channelId = await service.createChannel(admin, "log", "public", "mentions");

    await expect(service.replayNotified(alice, channelId)).resolves.toStrictEqual({
      events: [],
      lastSeq: 0,
      notificationLevel: "mentions",
    });

    await post(channelId);
    await post(channelId, [text("Look"), mention(alice)]);
    await post(channelId);

    const replay = await service.replayNotified(alice, channelId);

    expect(replay).toMatchObject({ lastSeq: 3, notificationLevel: "mentions" });
    expect(replay.events.map(({ type, streamSeq }) => [type, streamSeq])).toStrictEqual([
      ["message.appended", 2],
      ["mention.recorded", 2],
    ]);
    await expect(
      service.replayNotified(alice, channelId, { fromSeq: 3 }),
    ).resolves.toMatchObject({ events: [], lastSeq: 3 });
    await expect(
      service.replayNotified(alice, channelId, { notificationLevel: "none" }),
    ).resolves.toStrictEqual({ events: [], lastSeq: 3, notificationLevel: "none" });

    const all = await service.replayNotified(bot, channelId, { notificationLevel: "all" });

    expect(all.events.filter(({ type }) => type === "message.appended")).toHaveLength(3);
  });
});
