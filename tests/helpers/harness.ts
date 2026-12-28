import { createPgliteDatabase, type SqlDatabase } from "../../src/db.js";
import { InProcessEventBus } from "../../src/event-bus.js";
import { MessageLayer } from "../../src/service.js";
import type { Principal } from "../../src/types.js";

let counter = 0;
function uniqueId(prefix = "ml"): string {
  counter += 1;
  return `${prefix}-${Date.now()}-${counter}-${Math.random().toString(16).slice(2, 8)}`;
}

export async function createServiceHarness(): Promise<{
  db: SqlDatabase;
  service: MessageLayer;
  bus: InProcessEventBus;
  close: () => Promise<void>;
}> {
  const db = await createPgliteDatabase(`memory://${uniqueId("ml-test")}`);
  const bus = new InProcessEventBus();
  const service = new MessageLayer(db, { bus });
  return {
    db,
    service,
    bus,
    close: async () => {
      await db.close?.();
    },
  };
}

/**
 * Runs `write` against `other` with either one starting up to four queries late, so `other` lands
 * in every gap between the queries of `write` that don't share a transaction. `other` has to
 * succeed.
 */
export async function atEveryDelay(
  db: SqlDatabase,
  attempt: () => Promise<{
    readonly write: () => Promise<unknown>;
    readonly other: () => Promise<unknown>;
  }>,
): Promise<PromiseSettledResult<unknown>[]> {
  const results: PromiseSettledResult<unknown>[] = [];

  const after = async (queries: number, call: () => Promise<unknown>): Promise<unknown> => {
    for (let query = 0; query < queries; query += 1) {
      await db.query("SELECT 1");
    }

    return call();
  };

  for (let delay = -4; delay <= 4; delay += 1) {
    const { write, other } = await attempt();
    const [written, done] = await Promise.allSettled([after(-delay, write), after(delay, other)]);

    if (done.status === "rejected") {
      throw done.reason;
    }

    results.push(written);
  }

  return results;
}

export type TestOrg = {
  orgId: string;
  admin: Principal;
  adminActorId: string;
};

export async function bootstrapOrg(service: MessageLayer, name = "Acme"): Promise<TestOrg> {
  const orgId = await service.createOrg(name);
  const adminActorId = await service.createActor(orgId, "human", "admin");
  const admin: Principal = {
    actorId: adminActorId,
    orgId,
    scopes: ["grant:create", "channel:create", "thread:create", "message:append", "audit:read", "channel:admin"],
    provider: "test",
  };
  return { orgId, admin, adminActorId };
}

export async function principalFor(
  service: MessageLayer,
  orgId: string,
  displayName: string,
  actorType: "human" | "agent" | "app" = "human",
  scopes: string[] = [],
): Promise<Principal> {
  const actorId = await service.createActor(orgId, actorType, displayName);
  return { actorId, orgId, scopes, provider: "test" };
}
