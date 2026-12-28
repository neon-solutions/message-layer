import { afterAll, beforeAll, expect, test } from "vitest";
import type { SqlDatabase } from "../../src/db.js";
import { connect } from "../../src/db.js";
import { MessageLayer, ValidationError } from "../../src/service.js";
import type { Principal } from "../../src/types.js";

let db: SqlDatabase;
let service: MessageLayer;
let admin: Principal;
let channel: string;

beforeAll(async () => {
  db = await connect("memory://unstorable-values");
  service = new MessageLayer(db);

  const orgId = await service.createOrg("Acme");

  admin = {
    actorId: await service.createActor(orgId, "human", "admin"),
    orgId,
    scopes: ["channel:create", "grant:create"],
    provider: "test",
  };
  channel = await service.createChannel(admin, "general", "public");
});

afterAll(async () => {
  await service.dispose();
  await db.close?.();
});

test.each([
  ["a fraction", 1.5],
  ["a number beyond 32 bits", 2_147_483_648],
])("the embedded service names %s as invalid", async (_, seq) => {
  const moved = service.updateCursor(admin, channel, seq, 0);

  await expect(moved).rejects.toThrow(
    new ValidationError("lastSeenSeq must be an integer up to 2147483647"),
  );
  await expect(moved).rejects.toBeInstanceOf(ValidationError);
});

test("the embedded service names a text with U+0000 as invalid", async () => {
  const created = service.createChannel(admin, "gen\u0000eral", "public");

  await expect(created).rejects.toThrow(
    new ValidationError("text contains a character that can't be stored, such as U+0000"),
  );
  await expect(created).rejects.toBeInstanceOf(ValidationError);
});

test("the lowest integer and a limit that a denial never uses are fine", async () => {
  const id = await service.createPermissionRequest(admin, "tool:execute:deploy", "org", null);

  await service.resolvePermissionRequest(admin, id, false, { maxUses: 2_147_483_648 });

  await expect(
    service.listMessages(admin, channel, { afterSeq: -2_147_483_648 }),
  ).resolves.toEqual([]);
});
