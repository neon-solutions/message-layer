import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { bootstrapOrg, createServiceHarness, principalFor } from "../helpers/harness.js";
import { PermissionError, ValidationError } from "../../src/types.js";
import type { MessagePart } from "../../src/types.js";

let harness: Awaited<ReturnType<typeof createServiceHarness>>;

beforeEach(async () => {
  harness = await createServiceHarness();
});
afterEach(async () => {
  await harness.close();
});

async function bootstrapChannel(scoped: "public" | "private" = "public") {
  const { orgId, admin } = await bootstrapOrg(harness.service);
  const channelId = await harness.service.createChannel(admin, "general", scoped);
  return { orgId, admin, channelId };
}

describe("service.appendMessage", () => {
  test("returns streamSeq=1 for first message, 2 for second, idempotent replay for same key", async () => {
    const { admin, channelId } = await bootstrapChannel();
    const a = await harness.service.appendMessage(admin, {
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "a" } }],
      idempotencyKey: "a-1",
    });
    const b = await harness.service.appendMessage(admin, {
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "b" } }],
      idempotencyKey: "b-1",
    });
    const c = await harness.service.appendMessage(admin, {
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "dup" } }],
      idempotencyKey: "a-1",
    });
    if ("denied" in a && a.denied) throw new Error();
    if ("denied" in b && b.denied) throw new Error();
    if ("denied" in c && c.denied) throw new Error();
    expect(a.streamSeq).toBe(1);
    expect(b.streamSeq).toBe(2);
    expect(c.idempotent).toBe(true);
    expect(c.messageId).toBe(a.messageId);
  });

  test("rejects a malformed mention or command even under a key that was used before", async () => {
    const { admin, channelId } = await bootstrapChannel();
    const append = async (part: { type: "command" | "mention" | "text"; payload: { text?: string } }) =>
      harness.service.appendMessage(admin, {
        streamId: channelId,
        streamType: "channel",
        parts: [part],
        idempotencyKey: "k",
      });

    await append({ type: "text", payload: { text: "hi" } });

    await expect(append({ type: "mention", payload: {} })).rejects.toBeInstanceOf(ValidationError);
    await expect(append({ type: "command", payload: {} })).rejects.toBeInstanceOf(ValidationError);
  });

  test("rejects unknown part type", async () => {
    const { admin, channelId } = await bootstrapChannel();
    await expect(
      harness.service.appendMessage(admin, {
        streamId: channelId,
        streamType: "channel",
        // @ts-expect-error deliberate
        parts: [{ type: "bogus", payload: {} }],
        idempotencyKey: "x",
      }),
    ).rejects.toBeInstanceOf(Error);
  });

  test("rejects empty parts", async () => {
    const { admin, channelId } = await bootstrapChannel();
    await expect(
      harness.service.appendMessage(admin, {
        streamId: channelId,
        streamType: "channel",
        parts: [],
        idempotencyKey: "x",
      }),
    ).rejects.toBeInstanceOf(ValidationError);
  });

  test("rejects principal without grant", async () => {
    const { orgId, channelId } = await bootstrapChannel("public");
    const bob = await principalFor(harness.service, orgId, "bob");
    await expect(
      harness.service.appendMessage(bob, {
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "no" } }],
        idempotencyKey: "b-1",
      }),
    ).rejects.toBeInstanceOf(PermissionError);
  });

  test("autoRequestOnDeny returns a permission request instead of throwing", async () => {
    const { orgId, channelId } = await bootstrapChannel("public");
    const bob = await principalFor(harness.service, orgId, "bob");
    const res = await harness.service.appendMessage(bob, {
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "hi" } }],
      idempotencyKey: "b-1",
      autoRequestOnDeny: true,
    });
    if (!("denied" in res) || !res.denied) throw new Error("expected denial");
    expect(res.requestId).toMatch(/^[0-9a-f]{32}$/);
    expect(res.capability).toBe("message:append");
  });

  test("private channel membership is required even with message:append scope", async () => {
    // A principal with scope `message:append` shortcuts capability checks,
    // but must still pass privacy: not a channel member of a private channel.
    const { orgId, admin, channelId } = await bootstrapChannel("private");
    const bot = await principalFor(harness.service, orgId, "bot", "agent", ["message:append"]);
    await expect(
      harness.service.appendMessage(bot, {
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "text", payload: { text: "peek" } }],
        idempotencyKey: "x",
      }),
    ).rejects.toBeInstanceOf(PermissionError);
    await harness.service.addChannelMember(admin, channelId, bot.actorId);
    const ok = await harness.service.appendMessage(bot, {
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "peek" } }],
      idempotencyKey: "x",
    });
    if ("denied" in ok && ok.denied) throw new Error("unexpected denial");
    expect(ok.streamSeq).toBe(1);
  });

  test("emits message.appended event on the shared bus", async () => {
    const { admin, channelId } = await bootstrapChannel();
    const received: Array<{ type: string; seq: number | null }> = [];
    harness.bus.subscribe((e) => received.push({ type: e.type, seq: e.streamSeq }));
    await harness.service.appendMessage(admin, {
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "hi" } }],
      idempotencyKey: "b",
    });
    const appended = received.find((r) => r.type === "message.appended");
    expect(appended).toBeDefined();
    expect(appended?.seq).toBe(1);
  });

  test("records mention and command events for first-class parts", async () => {
    const { orgId, admin, channelId } = await bootstrapChannel("private");
    const mentioned = await principalFor(harness.service, orgId, "mentioned");
    await harness.service.addChannelMember(admin, channelId, mentioned.actorId);
    await harness.service.createGrant(
      admin,
      admin.actorId,
      "channel",
      channelId,
      "command:invoke",
    );

    const received: Array<{ type: string; payload: Record<string, unknown> }> = [];
    harness.bus.subscribe((event) => received.push({ type: event.type, payload: event.payload }));

    const result = await harness.service.appendMessage(admin, {
      streamId: channelId,
      streamType: "channel",
      parts: [
        { type: "text", payload: { text: "Run deploy for @mentioned" } },
        {
          type: "mention",
          payload: { actorId: mentioned.actorId, label: "@mentioned", start: 15, end: 25 },
        },
        {
          type: "command",
          payload: { command: "deploy", args: { env: "prod" }, invocationId: "inv-1" },
        },
      ],
      idempotencyKey: "mention-command-1",
    });
    if ("denied" in result && result.denied) throw new Error("unexpected deny");

    const mentionEvent = received.find((event) => event.type === "mention.recorded");
    expect(mentionEvent).toBeDefined();
    expect(mentionEvent?.payload.mentionedActorId).toBe(mentioned.actorId);

    const commandEvent = received.find((event) => event.type === "command.invoked");
    expect(commandEvent).toBeDefined();
    expect(commandEvent?.payload.command).toBe("deploy");
    expect(commandEvent?.payload.invocationId).toBe("inv-1");
  });

  test("rejects mention of actor outside org", async () => {
    const { admin, channelId } = await bootstrapChannel("public");
    const otherOrgId = await harness.service.createOrg("other");
    const outsider = await principalFor(harness.service, otherOrgId, "outsider");
    await expect(
      harness.service.appendMessage(admin, {
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "mention", payload: { actorId: outsider.actorId } }],
        idempotencyKey: "mention-outside-org",
      }),
    ).rejects.toBeInstanceOf(ValidationError);
  });

  test("rejects mention of non-member in private channel", async () => {
    const { orgId, admin, channelId } = await bootstrapChannel("private");
    const nonMember = await principalFor(harness.service, orgId, "non-member");
    await expect(
      harness.service.appendMessage(admin, {
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "mention", payload: { actorId: nonMember.actorId } }],
        idempotencyKey: "mention-private-non-member",
      }),
    ).rejects.toBeInstanceOf(ValidationError);
  });

  test("of several mentions, the first one that is not allowed names the refusal", async () => {
    const { orgId, admin, channelId } = await bootstrapChannel("private");
    const member = await principalFor(harness.service, orgId, "member");
    await harness.service.addChannelMember(admin, channelId, member.actorId);
    const nonMember = await principalFor(harness.service, orgId, "non-member");

    const mention = (...actorIds: readonly string[]) =>
      harness.service.appendMessage(admin, {
        streamId: channelId,
        streamType: "channel",
        parts: actorIds.map((actorId) => ({ type: "mention" as const, payload: { actorId } })),
        idempotencyKey: `mentions-${actorIds.join("-")}`,
      });

    await expect(mention(member.actorId, nonMember.actorId, "missing")).rejects.toThrow(
      `cannot mention actor without private stream access: ${nonMember.actorId}`,
    );
    await expect(mention(member.actorId, "missing", nonMember.actorId)).rejects.toThrow(
      "mentioned actor is not in principal org: missing",
    );
    await expect(mention(member.actorId, member.actorId)).resolves.toMatchObject({ streamSeq: 1 });
  });

  test("an unpaired surrogate names no actor and no command", async () => {
    const { admin, channelId } = await bootstrapChannel("public");
    await harness.service.createGrant(admin, admin.actorId, "channel", channelId, "command:invoke");

    const send = (part: MessagePart) =>
      harness.service.appendMessage(admin, {
        streamId: channelId,
        streamType: "channel",
        parts: [part],
        idempotencyKey: `surrogate-${part.type}`,
      });

    await expect(send({ type: "mention", payload: { actorId: "\ud800" } })).rejects.toBeInstanceOf(
      ValidationError,
    );
    await expect(send({ type: "command", payload: { command: "\ud800" } })).resolves.toMatchObject({
      streamSeq: 1,
    });
  });

  test("requires command:invoke for command parts", async () => {
    const { orgId, channelId, admin } = await bootstrapChannel("public");
    const bob = await principalFor(harness.service, orgId, "bob");
    await harness.service.createGrant(admin, bob.actorId, "channel", channelId, "message:append");
    await expect(
      harness.service.appendMessage(bob, {
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "command", payload: { command: "help", args: { topic: "build" } } }],
        idempotencyKey: "command-without-capability",
      }),
    ).rejects.toBeInstanceOf(PermissionError);
  });

  test("command part denial can auto-open permission request", async () => {
    const { orgId, channelId, admin } = await bootstrapChannel("public");
    const bob = await principalFor(harness.service, orgId, "bob");
    await harness.service.createGrant(admin, bob.actorId, "channel", channelId, "message:append");
    const denied = await harness.service.appendMessage(bob, {
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "command", payload: { command: "status", args: { verbose: true } } }],
      idempotencyKey: "command-auto-request",
      autoRequestOnDeny: true,
    });
    if (!("denied" in denied) || !denied.denied) throw new Error("expected denied result");
    expect(denied.capability).toBe("command:invoke");
    const request = await harness.service.getPermissionRequest(admin, denied.requestId);
    expect(request?.action).toBe("command:invoke");
    expect(request?.context.kind).toBe("command.invoke");
  });
});

describe("service.redactMessage", () => {
  test("author can redact own message; parts disappear but slot stays", async () => {
    const { admin, channelId } = await bootstrapChannel();
    const appended = await harness.service.appendMessage(admin, {
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "oops" } }],
      idempotencyKey: "a",
    });
    if ("denied" in appended && appended.denied) throw new Error();
    await harness.service.redactMessage(admin, appended.messageId, "typo");
    const [msg] = await harness.service.listMessages(admin, channelId, { streamType: "channel" });
    expect(msg.redacted).toBe(true);
    expect(msg.parts).toHaveLength(0);
    expect(msg.streamSeq).toBe(appended.streamSeq);
  });

  test("other principal without message:redact cannot redact", async () => {
    const { orgId, admin, channelId } = await bootstrapChannel();
    const bob = await principalFor(harness.service, orgId, "bob");
    await harness.service.createGrant(admin, bob.actorId, "channel", channelId, "message:append");
    const msg = await harness.service.appendMessage(bob, {
      streamId: channelId,
      streamType: "channel",
      parts: [{ type: "text", payload: { text: "mine" } }],
      idempotencyKey: "a",
    });
    if ("denied" in msg && msg.denied) throw new Error();
    const carol = await principalFor(harness.service, orgId, "carol");
    await expect(harness.service.redactMessage(carol, msg.messageId)).rejects.toBeInstanceOf(PermissionError);
  });
});

describe("service.editMessage", () => {
  const text = (value: string): MessagePart[] => [{ type: "text", payload: { text: value } }];

  async function posted(parts: MessagePart[] = text("first")) {
    const world = await bootstrapChannel("private");
    const { messageId } = await harness.service.appendMessage(world.admin, {
      streamId: world.channelId,
      streamType: "channel",
      parts,
      idempotencyKey: "a",
    });
    return { ...world, messageId };
  }

  test("a reader gets the latest version, and a follower gets the edit after the message", async () => {
    const { admin, channelId, messageId } = await posted();
    await harness.service.editMessage(admin, messageId, text("second"));
    await harness.service.editMessage(admin, messageId, text("third"));
    const next = await harness.service.appendMessage(admin, {
      streamId: channelId,
      streamType: "channel",
      parts: text("next"),
      idempotencyKey: "b",
    });
    expect(next.streamSeq).toBe(4);

    const [message] = await harness.service.listMessages(admin, channelId, { streamType: "channel" });
    expect(message).toMatchObject({
      id: messageId,
      streamSeq: 1,
      redacted: false,
      editedAt: expect.any(String),
      parts: [{ payload: { text: "third" } }],
    });

    const events = await harness.service.subscribe(admin, channelId, { streamType: "channel", fromSeq: 0 });
    expect(events.map(({ type, streamSeq }) => [type, streamSeq])).toEqual([
      ["message.appended", 1],
      ["message.edited", 2],
      ["message.edited", 3],
      ["message.appended", 4],
    ]);
    expect(events[2]!.payload).toMatchObject({ messageId, streamSeq: 1, partCount: 1 });
    expect(JSON.stringify(events)).not.toContain("third");
  });

  test("a redaction takes the next position too, and ends editing", async () => {
    const { admin, channelId, messageId } = await posted();
    await harness.service.redactMessage(admin, messageId);
    const events = await harness.service.subscribe(admin, channelId, { streamType: "channel", fromSeq: 1 });
    expect(events).toMatchObject([{ type: "message.redacted", streamSeq: 2 }]);
    await expect(harness.service.editMessage(admin, messageId, text("back"))).rejects.toThrow(
      "a redacted message can't be edited",
    );
  });

  test("only the author can edit, whatever else an actor may do", async () => {
    const { orgId, admin, channelId, messageId } = await posted();
    const moderator = await principalFor(harness.service, orgId, "mod", "human", [
      "message:append",
      "message:redact",
      "channel:admin",
    ]);
    await harness.service.addChannelMember(admin, channelId, moderator.actorId);
    await expect(harness.service.editMessage(moderator, messageId, text("no"))).rejects.toBeInstanceOf(
      PermissionError,
    );
    await expect(harness.service.editMessage(admin, "missing", text("no"))).rejects.toThrow("not found");
  });

  test("an author who lost access to the channel can't edit", async () => {
    const { orgId, admin, channelId } = await posted();
    const bob = await principalFor(harness.service, orgId, "bob", "human", ["message:append"]);
    await harness.service.addChannelMember(admin, channelId, bob.actorId);
    const { messageId } = await harness.service.appendMessage(bob, {
      streamId: channelId,
      streamType: "channel",
      parts: text("mine"),
      idempotencyKey: "b",
    });
    await harness.service.removeChannelMember(admin, channelId, bob.actorId);
    await expect(harness.service.editMessage(bob, messageId, text("no"))).rejects.toBeInstanceOf(
      PermissionError,
    );
  });

  test("the same content again leaves no trace", async () => {
    const { admin, channelId, messageId } = await posted();
    await harness.service.editMessage(admin, messageId, text("first"));
    const [message] = await harness.service.listMessages(admin, channelId, { streamType: "channel" });
    expect(message!.editedAt).toBeNull();
    expect(await harness.service.subscribe(admin, channelId, { streamType: "channel", fromSeq: 0 })).toHaveLength(1);
  });

  test("a page of the stream never ends between two events of one write", async () => {
    const world = await bootstrapChannel("private");
    const { orgId, admin, channelId } = world;
    const ana = await principalFor(harness.service, orgId, "ana");
    await harness.service.addChannelMember(admin, channelId, ana.actorId);
    for (const idempotencyKey of ["a", "b"]) {
      await harness.service.appendMessage(admin, {
        streamId: channelId,
        streamType: "channel",
        parts: [{ type: "mention", payload: { actorId: ana.actorId } }],
        idempotencyKey,
      });
    }
    const page = async (fromSeq: number) =>
      (await harness.service.subscribe(admin, channelId, { fromSeq, limit: 1 })).map(
        ({ type, streamSeq }) => [type, streamSeq],
      );
    expect(await page(0)).toEqual([["message.appended", 1], ["mention.recorded", 1]]);
    expect(await page(1)).toEqual([["message.appended", 2], ["mention.recorded", 2]]);
    expect(await page(2)).toEqual([]);
  });

  test("an edit tells only the actors it newly mentions, and refuses invalid parts", async () => {
    const world = await bootstrapChannel("private");
    const { orgId, admin, channelId } = world;
    const [ana, ben] = [
      await principalFor(harness.service, orgId, "ana"),
      await principalFor(harness.service, orgId, "ben"),
    ];
    await harness.service.addChannelMember(admin, channelId, ana.actorId);
    await harness.service.addChannelMember(admin, channelId, ben.actorId);
    const outsider = await principalFor(harness.service, orgId, "outsider");
    const mention = (actorId: string): MessagePart => ({ type: "mention", payload: { actorId } });
    const { messageId } = await harness.service.appendMessage(admin, {
      streamId: channelId,
      streamType: "channel",
      parts: [mention(ana.actorId)],
      idempotencyKey: "a",
    });
    await harness.service.editMessage(admin, messageId, [mention(ana.actorId), mention(ben.actorId)]);
    const events = await harness.service.subscribe(admin, channelId, { streamType: "channel", fromSeq: 1 });
    expect(events.map(({ type, payload }) => [type, payload.mentionedActorId])).toEqual([
      ["message.edited", undefined],
      ["mention.recorded", ben.actorId],
    ]);
    const mentioned = await harness.service.queryMessages(ben, { mentionedActorId: ben.actorId });
    expect(mentioned.messages.map(({ id }) => id)).toEqual([messageId]);

    await expect(
      harness.service.editMessage(admin, messageId, [mention(outsider.actorId)]),
    ).rejects.toBeInstanceOf(ValidationError);
    await expect(harness.service.editMessage(admin, messageId, [])).rejects.toThrow("non-empty");
    await expect(
      harness.service.editMessage(admin, messageId, [
        { type: "command", payload: { command: "deploy" } },
      ]),
    ).rejects.toThrow("a message with a command can't be edited");
  });
});
