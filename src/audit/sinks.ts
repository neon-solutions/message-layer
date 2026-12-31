import { Predicate } from "effect";
import type { AuditRow } from "../core/types.js";

/** One entry of the audit log. `orgId` and `seq` together identify it. */
export type AuditEvent = AuditRow & {
  readonly orgId: string;
  /** Rises within an org, with gaps, because all orgs share the numbers. */
  readonly seq: number;
};

/** Entries that a sink will never take, so another attempt is of no use. */
export type AuditRejection = {
  readonly rejected: number;
  readonly reason: string;
};

/**
 * Gets a copy of the audit log, such as `otlp({ url })`. The log itself stays in the database, which
 * the hash chain and `verifyAuditChain` need.
 */
export type AuditSink = {
  /** Under this name the database stores how far the sink is. A new name starts at the first entry. */
  readonly name: string;
  /**
   * Gets up to 100 entries of one org, in the order of the log. Throw to get the same entries again
   * later. An entry can come twice, also when this did not fail. `signal` aborts after two minutes.
   * After that, or a `TimeoutError` of your own, the entries come again in smaller batches.
   */
  readonly write: (
    events: readonly AuditEvent[],
    options: { readonly signal: AbortSignal },
  ) => Promise<AuditRejection | undefined> | Promise<void>;
};

export type AuditOptions = {
  readonly sinks: readonly AuditSink[];
};

/** Two sinks with one name would share their position, and each would miss entries. */
export const requireSinkNames = (sinks: readonly AuditSink[]): void => {
  const names = new Set(
    // JavaScript callers can leave the name out.
    sinks.flatMap(({ name }) => (Predicate.isString(name) && name.length > 0 ? [name] : [])),
  );

  if (names.size < sinks.length) {
    throw new Error("Every audit sink needs a name of its own");
  }
};
