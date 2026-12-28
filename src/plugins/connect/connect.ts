import type { DbClient } from "../../db.js";
import { decodeSqlRows } from "../sql-decode.js";
import { receiveDelivery } from "./inbound.js";
import { flushLink } from "./outbound.js";
import { CONNECT_SCHEMA_SQL, StatusRowSchema } from "./schemas.js";
import type { ConnectConnection } from "./schemas.js";
import { mapInOrder } from "./sequence.js";
import { publicKeyOf, readPrivateKey, readPublicKey } from "./signing.js";
import { openLink, pendingStreams, recordError } from "./store.js";
import type { ConnectDeps, Link } from "./store.js";

const DEFAULT_TIMEOUT_MS = 15_000;
const DEFAULT_MAX_ARTIFACT_BYTES = 4 * 1024 * 1024;
const MAX_TEXT_BODY_BYTES = 1024 * 1024;
const LOOPBACK_HOSTS: ReadonlySet<string> = new Set(["localhost", "127.0.0.1", "[::1]"]);

export type ConnectOptions = ConnectDeps & {
  /** This instance's private key from `generateConnectKeyPair()`. */
  readonly privateKey: string;
  readonly connections: readonly ConnectConnection[];
  /** Attachment bytes sent and accepted per message. Defaults to 4 MiB. */
  readonly maxArtifactBytes?: number;
  readonly timeoutMs?: number;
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
  readonly status: () => Promise<readonly ConnectStatus[]>;
};

const assertPeerUrl = ({ id, peer }: ConnectConnection): void => {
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

  const links = await mapInOrder(connections, async (connection) => {
    assertPeerUrl(connection);

    const label = `peer.publicKey of "${connection.id}"`;

    return openLink(deps, connection, readPublicKey(connection.peer.publicKey, label));
  });

  return new Map(links.map((link) => [link.id, link]));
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
  const links = await openLinks(deps, options.connections);

  const flushOne = async (link: Link): Promise<void> => {
    try {
      await flushLink(deps, link, {
        privateKey,
        maxArtifactBytes,
        timeoutMs: options.timeoutMs ?? DEFAULT_TIMEOUT_MS,
      });
    } catch (error) {
      logger(`[connect] ${link.id}: ${String(error)}`);

      try {
        await recordError(deps, link.id, String(error));
      } catch (dbError) {
        logger(`[connect] ${link.id}: could not record the error: ${String(dbError)}`);
      }
    }
  };

  return {
    publicKey,
    fetch: async (request) => {
      try {
        return await receiveDelivery(deps, request, {
          links,
          publicKey,
          maxBodyBytes: Math.ceil((maxArtifactBytes * 4) / 3) + MAX_TEXT_BODY_BYTES,
        });
      } catch (error) {
        logger(`[connect] delivery failed: ${String(error)}`);

        return Response.json({ error: "delivery failed", code: "INTERNAL" }, { status: 500 });
      }
    },
    flush: coalesce(async () => {
      await Promise.all([...links.values()].map(async (link) => flushOne(link)));
    }),
    status: async () => {
      const { rows } = await db.query(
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
    },
  };
};
