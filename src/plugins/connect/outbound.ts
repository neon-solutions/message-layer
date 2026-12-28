import { randomUUID } from "node:crypto";
import type { KeyObject } from "node:crypto";
import { Option, Predicate, Schema } from "effect";
import type { JsonObject } from "../../core/schemas.js";
import { NotFoundError, PermissionError } from "../../types.js";
import type { MessageRecord } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import { ActorRowSchema, ReceiptSchema } from "./schemas.js";
import type { Delivery, WirePart } from "./schemas.js";
import { mapInOrder } from "./sequence.js";
import { digestOf, signDelivery } from "./signing.js";
import {
  acquireLease,
  advanceCursor,
  isActive,
  isRedacted,
  pendingStreams,
  rejectMessage,
  releaseLease,
  remoteIdsByActor,
  renewLease,
} from "./store.js";
import type { ConnectDeps, Lease, Link, PendingStream } from "./store.js";
import { readBody, toLine } from "./text.js";

const PAGE_SIZE = 50;
const MAX_REPLY_BYTES = 64 * 1024;
const MAX_REASON_LENGTH = 300;

export type OutboundOptions = {
  readonly privateKey: KeyObject;
  readonly timeoutMs: number;
  readonly maxArtifactBytes: number;
  readonly logger: (message: string) => void;
  /** Ends sending when aborted. */
  readonly signal: AbortSignal;
};

type SendOptions = OutboundOptions & { readonly lease: Lease };

type Author = Delivery["message"]["author"];

type OutgoingMessage = {
  readonly record: MessageRecord;
  readonly stream: PendingStream;
  readonly author: Author;
  readonly remoteActors: ReadonlyMap<string, string>;
};

const textPart = (text: string): WirePart => ({ type: "text", text });

const textOf = (payload: JsonObject, key: string): string => {
  const value = payload[key];

  return Predicate.isString(value) ? value : "";
};

const loadActors = async (
  deps: ConnectDeps,
  orgId: string,
  ids: readonly string[],
): Promise<ReadonlyMap<string, Author>> => {
  const { rows } = await deps.db.query(
    `SELECT id,type,display_name FROM actors WHERE org_id=? AND id IN (${ids.map(() => "?").join(",")})`,
    [orgId, ...ids],
  );

  return new Map(
    decodeSqlRows(ActorRowSchema, rows, "actors").map((row) => [
      row.id,
      { id: row.id, name: row.display_name, type: row.type },
    ]),
  );
};

const mentionPart = async (
  deps: ConnectDeps,
  link: Link,
  message: OutgoingMessage,
  payload: JsonObject,
): Promise<WirePart> => {
  // Core trims the id too, but stores it as it was posted.
  const actorId = textOf(payload, "actorId").trim();
  const remoteId = message.remoteActors.get(actorId) ?? "";
  const actors = await loadActors(deps, link.orgId, [actorId]);
  const label = textOf(payload, "label") || textOf({ ...actors.get(actorId) }, "name");

  return remoteId.length > 0
    ? { type: "mention", actorId: remoteId, label }
    : textPart(`@${label}`);
};

const sendSignal = ({
  signal,
  timeoutMs,
}: Pick<OutboundOptions, "signal" | "timeoutMs">): AbortSignal =>
  AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]);

/** Storage adapters take no signal, and a read that never ends would block `stop` and later sends. */
const orAbort = async <T>(work: Promise<T>, signal: AbortSignal): Promise<T> => {
  const aborted = Promise.withResolvers<never>();

  const onAbort = (): void => {
    aborted.reject(signal.reason);
  };

  signal.addEventListener("abort", onAbort, { once: true });

  try {
    return await Promise.race([work, aborted.promise]);
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
};

const attachmentPart = async (
  deps: ConnectDeps,
  link: Link,
  input: {
    readonly streamId: string;
    readonly artifactId: string;
    readonly remainingBytes: number;
  },
  options: OutboundOptions,
): Promise<{ readonly part: WirePart; readonly bytes: number }> => {
  try {
    const metadata = await deps.service.getArtifactMetadata(link.principal, input.artifactId);

    // A message can name any artifact id, including one from a channel that isn't shared.
    if (metadata.streamId !== input.streamId || metadata.deleted) {
      return { part: textPart("[attachment not shared]"), bytes: 0 };
    }

    if (metadata.size > input.remainingBytes) {
      return {
        part: textPart(`[attachment ${metadata.filename} not shared: too large]`),
        bytes: 0,
      };
    }

    const signal = sendSignal(options);

    signal.throwIfAborted();

    const { content } = await orAbort(
      deps.service.downloadArtifact(link.principal, input.artifactId),
      signal,
    );

    return {
      part: {
        type: "artifact",
        filename: metadata.filename,
        contentType: metadata.contentType,
        content: content.toString("base64"),
      },
      bytes: metadata.size,
    };
  } catch (error) {
    if (error instanceof PermissionError || error instanceof NotFoundError) {
      return { part: textPart("[attachment not shared]"), bytes: 0 };
    }

    throw error;
  }
};

const buildDelivery = async (
  deps: ConnectDeps,
  link: Link,
  message: OutgoingMessage,
  options: OutboundOptions,
): Promise<Delivery> => {
  let remainingBytes = options.maxArtifactBytes;

  const parts = await mapInOrder(
    message.record.parts,
    async ({ type, payload }): Promise<WirePart> => {
      if (type === "text") {
        return textPart(textOf(payload, "text"));
      }

      if (type === "mention") {
        return mentionPart(deps, link, message, payload);
      }

      if (type !== "artifact") {
        return textPart(`[${type} not shared]`);
      }

      const { part, bytes } = await attachmentPart(
        deps,
        link,
        {
          streamId: message.stream.streamId,
          // Postgres refuses a NUL in a parameter, and the failed lookup would block the stream for good.
          artifactId: textOf(payload, "artifactId").replaceAll("\0", ""),
          remainingBytes,
        },
        options,
      );

      remainingBytes -= bytes;

      return part;
    },
  );

  return {
    message: { id: message.record.id, author: message.author, parts },
    thread: message.stream.parent ?? undefined,
  };
};

type DeliveryResult = {
  readonly status: number;
  readonly isAccepted: boolean;
  readonly reason: string;
};

const decodeReceipt = Schema.decodeUnknownOption(Schema.fromJsonString(ReceiptSchema));

const postDelivery = async (
  link: Link,
  delivery: Delivery,
  options: OutboundOptions,
): Promise<DeliveryResult> => {
  const body = JSON.stringify(delivery);
  const digest = digestOf(Buffer.from(body));
  const timestamp = String(Math.floor(Date.now() / 1000));

  const signature = signDelivery(
    {
      connectionId: link.id,
      recipientPublicKey: link.peer.publicKey,
      timestamp,
      digest,
    },
    options.privateKey,
  );

  const response = await fetch(link.peer.url, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-connect-id": link.id,
      "x-connect-timestamp": timestamp,
      "x-connect-digest": digest,
      "x-connect-signature": signature,
    },
    body,
    redirect: "error",
    signal: sendSignal(options),
  });

  const reply = String((await readBody(response.body, MAX_REPLY_BYTES)) ?? "");

  return {
    status: response.status,
    // A proxy's maintenance page can answer 200 too, and moving on would lose the message.
    isAccepted: response.status === 200 && Option.isSome(decodeReceipt(reply)),
    reason: `peer answered ${response.status}: ${toLine(reply, MAX_REASON_LENGTH)}`,
  };
};

const assertMaySend = async (deps: ConnectDeps, link: Link, lease: Lease): Promise<void> => {
  if (!(await renewLease(deps, link.id, lease))) {
    throw new Error("another host took over sending");
  }

  if (!(await isActive(deps, link))) {
    throw new Error("sharing is paused: the connection's actor is not in the channel");
  }
};

/** Null when the message or its parent was redacted, which can happen until the moment it is sent. */
const attemptDelivery = async (
  deps: ConnectDeps,
  link: Link,
  message: OutgoingMessage,
  options: SendOptions,
): Promise<DeliveryResult | null> => {
  const delivery = await buildDelivery(deps, link, message, options);

  await assertMaySend(deps, link, options.lease);

  const { streamId } = message.stream;

  return (await isRedacted(deps, { streamId, id: message.record.id }))
    ? null
    : postDelivery(link, delivery, options);
};

const sendMessage = async (
  deps: ConnectDeps,
  link: Link,
  message: OutgoingMessage,
  options: SendOptions,
): Promise<void> => {
  const { streamId } = message.stream;
  const { id, streamSeq: seq } = message.record;
  const full = await attemptDelivery(deps, link, message, options);

  const result =
    full?.status === 413
      ? await attemptDelivery(deps, link, message, { ...options, maxArtifactBytes: 0 })
      : full;

  if (result === null || result.isAccepted) {
    await advanceCursor(deps.db, link.id, streamId, seq);
  } else if (result.status === 413 || result.status === 422) {
    await rejectMessage(deps, link.id, { streamId, seq }, result.reason);
    options.logger(`[connect] ${link.id}: message ${id} rejected: ${result.reason}`);
  } else {
    throw new Error(result.reason);
  }
};

const flushStream = async (
  deps: ConnectDeps,
  link: Link,
  stream: PendingStream,
  options: SendOptions,
): Promise<void> => {
  const page = await deps.service.listMessages(link.principal, stream.streamId, {
    streamType: stream.streamType,
    afterSeq: stream.afterSeq,
    limit: PAGE_SIZE,
  });

  // Later messages wait for the next pass, so a busy channel can't hold back its threads.
  const records = page.filter((record) => record.streamSeq <= stream.lastSeq);
  const last = records.at(-1);

  if (last === undefined) {
    // Skips numbers no message has anymore, so the stream doesn't stay pending forever.
    await advanceCursor(deps.db, link.id, stream.streamId, stream.lastSeq);

    return;
  }

  // Read after the messages: an author is linked before their first message is stored, so a
  // received message is always recognised and never sent back.
  const remoteActors = await remoteIdsByActor(deps, link);

  const authors = await loadActors(deps, link.orgId, [
    ...new Set(records.map((record) => record.actorId)),
  ]);

  await mapInOrder(records, async (record) => {
    const author = authors.get(record.actorId);

    if (author !== undefined && !record.redacted && !remoteActors.has(record.actorId)) {
      await sendMessage(deps, link, { record, stream, author, remoteActors }, options);
    }
  });

  await advanceCursor(deps.db, link.id, stream.streamId, last.streamSeq);

  if (last.streamSeq < stream.lastSeq) {
    await flushStream(deps, link, { ...stream, afterSeq: last.streamSeq }, options);
  }
};

/** Throws on the first temporary failure or when stopped. False if another host is sending. */
export const flushLink = async (
  deps: ConnectDeps,
  link: Link,
  options: OutboundOptions,
): Promise<boolean> => {
  options.signal.throwIfAborted();

  const lease: Lease = { owner: randomUUID(), durationMs: 2 * options.timeoutMs + 30_000 };

  if (!(await acquireLease(deps, link, lease))) {
    return false;
  }

  try {
    await mapInOrder(await pendingStreams(deps, link.id), async (stream) =>
      flushStream(deps, link, stream, { ...options, lease }),
    );
  } finally {
    try {
      await releaseLease(deps, link.id, lease.owner);
    } catch (error) {
      // It runs out on its own, and throwing here would hide why sending failed.
      options.logger(`[connect] ${link.id}: could not release the lease: ${String(error)}`);
    }
  }

  // A host that found the lease taken left its message to this one, possibly after the last read.
  const left = await pendingStreams(deps, link.id);

  if (left.length > 0) {
    await flushLink(deps, link, options);
  }

  return true;
};
