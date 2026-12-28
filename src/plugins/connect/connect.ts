import { Predicate } from "effect";
import type { DbClient } from "../../db.js";
import { decodeSqlRows } from "../sql-decode.js";
import { pendingStreams } from "./changes.js";
import { receiveDelivery } from "./inbound.js";
import { flushLink } from "./outbound.js";
import { CONNECT_SCHEMA_SQL, StatusRowSchema } from "./schemas.js";
import type { ConnectConnection } from "./schemas.js";
import { mapInOrder } from "./sequence.js";
import { publicKeyOf, readPrivateKey, readPublicKey } from "./signing.js";
import { openLink, recordError } from "./store.js";
import type { ConnectDeps, Link } from "./store.js";

const DEFAULT_TIMEOUT_MS = 15_000;
const DEFAULT_RETRY_INTERVAL_MS = 30_000;
const MAX_SKIPPED_INTERVALS = 10;
const DEFAULT_MAX_ARTIFACT_BYTES = 4 * 1024 * 1024;
const LOOPBACK_HOSTS: ReadonlySet<string> = new Set(["localhost", "127.0.0.1", "[::1]"]);

export type ConnectOptions = ConnectDeps & {
  /** This instance's private key from `generateConnectKeyPair()`. */
  readonly privateKey: string;
  readonly connections: readonly ConnectConnection[];
  /** Attachment bytes sent and accepted per message. Defaults to 4 MiB. */
  readonly maxArtifactBytes?: number;
  readonly timeoutMs?: number;
  /** How often you call `retry`. Its waits are multiples of this. Defaults to 30 seconds. */
  readonly retryIntervalMs?: number;
  readonly logger?: (message: string) => void;
};

export type ConnectStatus = {
  readonly id: string;
  /** Channels and threads with messages the peer hasn't accepted yet. */
  readonly pendingStreams: number;
  readonly rejectedMessages: number;
  readonly lastError: string | null;
  readonly lastErrorAt: string | null;
};

export type Connect = {
  /** Give this to the peer. */
  readonly publicKey: string;
  /** Answers the peer's deliveries. Mount it at the URL the peer has as `peer.url`. */
  readonly fetch: (request: Request) => Promise<Response>;
  /** Sends what is pending. Failures are logged, kept in `status()` and retried by the next flush. */
  readonly flush: () => Promise<void>;
  /**
   * For timers and message events: a `flush` that leaves out connections that keep failing, for up
   * to ten retry intervals. Without that, a paused peer gets the same attachment every time.
   */
  readonly retry: () => Promise<void>;
  readonly status: () => Promise<readonly ConnectStatus[]>;
  /**
   * Stops sending for good. Call it before closing the database. A delivery in progress is cut off
   * and sent again by the next start.
   */
  readonly stop: () => Promise<void>;
};

/** The id travels in a header and is recorded for good, so a bad one has to fail first. */
const assertId = ({ id }: ConnectConnection): void => {
  if (!/^[\w.:-]+$/u.test(id)) {
    throw new Error(`connect: id "${id}" can only contain letters, digits and . _ : -`);
  }
};

const assertPeerUrl = ({ id, peer }: ConnectConnection): void => {
  if (!URL.canParse(peer.url)) {
    throw new Error(`connect: peer.url of "${id}" is not a URL`);
  }

  const url = new URL(peer.url);

  if (url.protocol !== "https:" && !(url.protocol === "http:" && LOOPBACK_HOSTS.has(url.hostname))) {
    throw new Error(`connect: peer.url of "${id}" must use https`);
  }
};

const assertUnique = (values: readonly string[], label: string): void => {
  const repeated = values.find((value, index) => values.indexOf(value) !== index);

  if (repeated !== undefined) {
    throw new Error(`connect: ${label} ${repeated} is used by more than one connection`);
  }
};

const openLinks = async (
  deps: ConnectDeps,
  connections: readonly ConnectConnection[],
): Promise<ReadonlyMap<string, Link>> => {
  if (connections.length === 0) {
    throw new Error("connect: add at least one connection");
  }

  assertUnique(
    connections.map((connection) => connection.id),
    "id",
  );
  assertUnique(
    connections.map((connection) => connection.channelId),
    "channel",
  );

  const checked = connections.map((connection) => {
    assertId(connection);
    assertPeerUrl(connection);

    const label = `peer.publicKey of "${connection.id}"`;

    return { connection, peerKey: readPublicKey(connection.peer.publicKey, label) };
  });

  const links = await mapInOrder(checked, async ({ connection, peerKey }) =>
    openLink(deps, connection, peerKey),
  );

  return new Map(links.map((link) => [link.id, link]));
};

const assertMigrated = async (db: DbClient): Promise<void> => {
  const { rows } = await db.query(
    "SELECT 1 WHERE to_regclass('connect_connections') IS NOT NULL",
  );

  if (rows.length === 0) {
    throw new Error("connect: tables are missing; run migrateConnect(db) first");
  }
};

/** Creates Connect's tables. Safe to run again. */
export const migrateConnect = async (db: DbClient): Promise<void> => {
  await mapInOrder(CONNECT_SCHEMA_SQL, async (statement) => db.query(statement));
};

/** Runs `pass` once at a time. Calls during a pass share one more pass, so none misses new work. */
const coalesce = (pass: () => Promise<void>): (() => Promise<void>) => {
  let current: Promise<void> = Promise.resolve();
  let queued: Promise<void> | null = null;

  const runNext = async (previous: Promise<void>): Promise<void> => {
    await previous;
    queued = null;
    await pass();
  };

  return async () => {
    if (queued === null) {
      queued = runNext(current);
      current = queued;
    }

    return queued;
  };
};

const readStatus = async (
  deps: ConnectDeps,
  links: ReadonlyMap<string, Link>,
): Promise<readonly ConnectStatus[]> => {
  const { rows } = await deps.db.query(
    "SELECT id,rejected_count,last_error,last_error_at FROM connect_connections ORDER BY id",
  );

  const own = decodeSqlRows(StatusRowSchema, rows, "connect_connections").filter((row) =>
    links.has(row.id),
  );

  return Promise.all(
    own.map(async (row) => {
      const pending = await pendingStreams(deps, row.id);

      return {
        id: row.id,
        pendingStreams: pending.length,
        rejectedMessages: row.rejected_count,
        lastError: row.last_error,
        lastErrorAt: row.last_error_at,
      };
    }),
  );
};

/** Logs once per connection, and once for unknown ids: anyone can send a delivery that is refused. */
const createRefusalLog = (logger: (message: string) => void) => {
  const logged = new Set<string | null>();

  return (connectionId: string | null, reason: string): void => {
    if (!logged.has(connectionId)) {
      logged.add(connectionId);
      logger(`[connect] refused a delivery: ${reason}`);
    }
  };
};

/** `retry` decides when its pass starts, since the pass before it may have failed. */
const createQueue = (isDue: () => boolean, send: () => Promise<void>) => {
  let isForced = false;

  const run = coalesce(async () => {
    const shouldSend = isForced || isDue();

    isForced = false;

    if (shouldSend) {
      await send();
    }
  });

  return {
    retry: run,
    flush: async (): Promise<void> => {
      isForced = true;
      await run();
    },
  };
};

/** Skips no interval after the first failure of a connection, then 1, 3, 7 and at most 10. */
const createBackoff = (intervalMs: number) => {
  const failures = new Map<string, { readonly count: number; readonly retryAt: number }>();

  return {
    isDue: (id: string): boolean => Date.now() >= (failures.get(id)?.retryAt ?? 0),
    succeed: (id: string): boolean => failures.delete(id),
    fail: (id: string): void => {
      const count = failures.get(id)?.count ?? 0;
      const skipped = Math.min(2 ** count - 1, MAX_SKIPPED_INTERVALS);

      failures.set(id, { count: count + 1, retryAt: Date.now() + skipped * intervalMs });
    },
  };
};

/**
 * Shares channels with other message-layer instances. Sharing starts with the first message after
 * the first call for a connection, so create it at startup rather than on the first post.
 */
export const createConnect = async (options: ConnectOptions): Promise<Connect> => {
  const { db, service, logger = console.error } = options;
  const deps: ConnectDeps = { db, service };
  const maxArtifactBytes = options.maxArtifactBytes ?? DEFAULT_MAX_ARTIFACT_BYTES;
  const privateKey = readPrivateKey(options.privateKey);
  const publicKey = publicKeyOf(privateKey);

  await assertMigrated(db);

  const links = await openLinks(deps, options.connections);
  const onRefused = createRefusalLog(logger);

  const backoff = createBackoff(options.retryIntervalMs ?? DEFAULT_RETRY_INTERVAL_MS);
  const stopping = new AbortController();

  const flushOne = async (link: Link): Promise<void> => {
    try {
      const hasSent = await flushLink(deps, link, {
        privateKey,
        maxArtifactBytes,
        timeoutMs: options.timeoutMs ?? DEFAULT_TIMEOUT_MS,
        logger,
        signal: stopping.signal,
      });

      if (hasSent) {
        backoff.succeed(link.id);
      }
    } catch (error) {
      if (stopping.signal.aborted) {
        return;
      }

      backoff.fail(link.id);

      // `fetch` only says "fetch failed". Its cause has the DNS, TLS or connection error code.
      const code =
        error instanceof Error && Predicate.hasProperty(error.cause, "code")
          ? ` (${String(error.cause.code)})`
          : "";

      const reason = `${String(error)}${code}`;

      logger(`[connect] ${link.id}: ${reason}`);

      try {
        await recordError(deps, link.id, reason);
      } catch (dbError) {
        logger(`[connect] ${link.id}: could not record the error: ${String(dbError)}`);
      }
    }
  };

  // One queue per connection, so a busy one can't hold back the others.
  const queues = [...links.values()].map((link) =>
    createQueue(
      () => backoff.isDue(link.id),
      async () => flushOne(link),
    ),
  );

  const flush = async (): Promise<void> => {
    await Promise.all(queues.map(async (queue) => queue.flush()));
  };

  return {
    publicKey,
    fetch: async (request) => {
      try {
        return await receiveDelivery(deps, request, {
          links,
          publicKey,
          maxArtifactBytes,
          onRefused,
        });
      } catch (error) {
        logger(`[connect] delivery failed: ${String(error)}`);

        return Response.json({ error: "delivery failed", code: "INTERNAL" }, { status: 500 });
      }
    },
    flush,
    retry: async () => {
      await Promise.all(queues.map(async (queue) => queue.retry()));
    },
    stop: async () => {
      stopping.abort();
      await flush();
    },
    status: async () => readStatus(deps, links),
  };
};
