import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { NotFoundError, PermissionError, ValidationError } from "../../src/types.js";
import type { MessagePart } from "../../src/types.js";
import { bootstrapOrg, createServiceHarness, principalFor } from "../helpers/harness.js";

let harness: Awaited<ReturnType<typeof createServiceHarness>>;

beforeEach(async () => {
  harness = await createServiceHarness();
});
afterEach(async () => {
  await harness.close();
});

const text = (value: string): MessagePart[] => [{ type: "text", payload: { text: value } }];

async function edited() {
  const { orgId, admin } = await bootstrapOrg(harness.service);
  const channelId = await harness.service.createChannel(admin, "general", "private");
  const { messageId } = await harness.service.appendMessage(admin, {
    streamId: channelId,
    streamType: "channel",
    parts: [...text("first"), { type: "tool_call", payload: { name: "lookup", args: { id: 1 } } }],
    idempotencyKey: "a",
  });
  await harness.service.editMessage(admin, messageId, text("second"));
  await harness.service.editMessage(admin, messageId, text("third"));
  return { orgId, admin, channelId, messageId };
}

const stored = async (): Promise<number> =>
  (await harness.db.query("SELECT message_id FROM message_versions")).rows.length;

describe("service.messageVersions", () => {
  test("returns what the message said before each edit, and when", async () => {
    const { orgId, admin, channelId, messageId } = await edited();
    const [message] = await harness.service.listMessages(admin, channelId);
    const edits = (await harness.service.auditRows(orgId)).filter((row) => row.eventType === "message.edited");

    expect(await harness.service.messageVersions(admin, messageId)).toEqual([
      {
        parts: [
          { index: 0, type: "text", payload: { text: "first" } },
          { index: 1, type: "tool_call", payload: { name: "lookup", args: { id: 1 } } },
        ],
        writtenAt: message!.createdAt,
        replacedAt: edits[0]!.payload.editedAt,
        replacedSeq: 2,
      },
      {
        parts: [{ index: 0, type: "text", payload: { text: "second" } }],
        writtenAt: edits[0]!.payload.editedAt,
        replacedAt: message!.editedAt,
        replacedSeq: 3,
      },
    ]);
    expect(await harness.service.verifyAuditChain(orgId)).toMatchObject({ valid: true });
  });

  test("pages through the versions by the position of the edit", async () => {
    const { admin, messageId } = await edited();
    const [first, ...rest] = await harness.service.messageVersions(admin, messageId, { limit: 1 });
    expect(rest).toEqual([]);
    expect(first!.parts[0]!.payload.text).toBe("first");
    const next = await harness.service.messageVersions(admin, messageId, { afterSeq: first!.replacedSeq });
    expect(next.map((version) => version.parts[0]!.payload.text)).toEqual(["second"]);
    await expect(harness.service.messageVersions(admin, messageId, { limit: 1.5 })).rejects.toBeInstanceOf(ValidationError);
  });

  test("an edit that changes nothing adds no version", async () => {
    const { admin, messageId } = await edited();
    await harness.service.editMessage(admin, messageId, text("third"));
    expect(await harness.service.messageVersions(admin, messageId)).toHaveLength(2);
  });

  test("needs audit:read and access to the message's channel, even for its author", async () => {
    const { orgId, admin, channelId, messageId } = await edited();
    const author = { ...admin, scopes: ["message:append"] };
    await expect(harness.service.messageVersions(author, messageId)).rejects.toThrow("missing audit:read scope");

    const auditor = await principalFor(harness.service, orgId, "auditor", "human", ["audit:read"]);
    await expect(harness.service.messageVersions(auditor, messageId)).rejects.toBeInstanceOf(PermissionError);
    await harness.service.addChannelMember(admin, channelId, auditor.actorId);
    expect(await harness.service.messageVersions(auditor, messageId)).toHaveLength(2);

    const { admin: outsider } = await bootstrapOrg(harness.service, "Globex");
    await expect(harness.service.messageVersions(outsider, messageId)).rejects.toBeInstanceOf(NotFoundError);
  });

  test("a redaction removes every version", async () => {
    const { orgId, admin, messageId } = await edited();
    await harness.service.redactMessage(admin, messageId, "leaked a token");
    expect(await harness.service.messageVersions(admin, messageId)).toEqual([]);
    expect(await stored()).toBe(0);
    expect(await harness.service.verifyAuditChain(orgId)).toMatchObject({ valid: true });
  });

  test("a message that a server without this table redacted shows no versions", async () => {
    const { admin, messageId } = await edited();
    await harness.db.query("UPDATE messages SET redacted=1 WHERE id=?", [messageId]);
    await harness.db.query("DELETE FROM message_parts WHERE message_id=?", [messageId]);
    expect(await harness.service.messageVersions(admin, messageId)).toEqual([]);
  });

  test("deleting the channel or the org removes them too", async () => {
    const { admin, channelId } = await edited();
    await harness.service.deleteChannel(admin, channelId);
    expect(await stored()).toBe(0);

    const other = await edited();
    await harness.service.deleteOrg({ ...other.admin, scopes: ["org:admin"] }, other.orgId);
    expect(await stored()).toBe(0);
  });
});
