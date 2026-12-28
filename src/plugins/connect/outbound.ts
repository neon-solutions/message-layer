import { randomUUID } from "node:crypto";
import type { KeyObject } from "node:crypto";
import { Option, Predicate, Schema } from "effect";
import type { JsonObject } from "../../core/schemas.js";
import { NotFoundError, PermissionError } from "../../types.js";
import type { MessageRecord } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import { isWithdrawn, listChanges, pendingStreams, recordWithheld } from "./changes.js";
import type { Change, PendingStream } from "./changes.js";
import { ActorRowSchema, ReceiptSchema } from "./schemas.js";
import type { Delivery, WireMessage, WirePart } from "./schemas.js";
import { mapInOrder } from "./sequence.js";
import { digestOf, signDelivery } from "./signing.js";
import {
  acquireLease,
  advanceCursor,
  isActive,
  recordAttempt,
  rejectMessage,
  releaseLease,
  remoteIdsByActor,
  renewLease,
} from "./store.js";
import type { ConnectDeps, Lease, Link } from "./store.js";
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

type Author = WireMessage["author"];

type OutgoingMessage = {
  readonly change: Change;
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

  const wire: WireMessage = {
    id: message.record.id,
    author: message.author,
    parts,
    revision: message.change.revision,
  };

  return message.change.kind === "edit"
    ? { edit: wire }
    : { message: wire, thread: message.stream.parent ?? undefined };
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

/** Null when the message was withdrawn, which can happen until the moment it is sent. */
const attemptDelivery = async (
  deps: ConnectDeps,
  link: Link,
  message: OutgoingMessage,
  options: SendOptions,
): Promise<DeliveryResult | null> => {
  const delivery = await buildDelivery(deps, link, message, options);

  await assertMaySend(deps, link, options.lease);

  if (await isWithdrawn(deps, link, message.stream.streamId, message.change)) {
    return null;
  }

  if (message.change.kind === "post" && message.stream.parent !== null) {
    await recordAttempt(deps, link.id, message.stream, message.change.seq);
  }

  return postDelivery(link, delivery, options);
};

const sendContent = async (
  deps: ConnectDeps,
  link: Link,
  message: OutgoingMessage,
  options: SendOptions,
): Promise<DeliveryResult | null> => {
  const full = await attemptDelivery(deps, link, message, options);

  return full?.status === 413
    ? attemptDelivery(deps, link, message, { ...options, maxArtifactBytes: 0 })
    : full;
};

const sendRedaction = async (
  deps: ConnectDeps,
  link: Link,
  id: string,
  options: SendOptions,
): Promise<DeliveryResult> => {
  await assertMaySend(deps, link, options.lease);

  return postDelivery(link, { redaction: { id } }, options);
};

/** The version to send. Null when the message is gone or was redacted since. */
const readRecord = async (
  deps: ConnectDeps,
  link: Link,
  stream: PendingStream,
  change: Change,
): Promise<MessageRecord | null> => {
  const [record] = await deps.service.listMessages(link.principal, stream.streamId, {
    streamType: stream.streamType,
    afterSeq: change.stream_seq - 1,
    limit: 1,
  });

  return record?.id === change.id && !record.redacted ? record : null;
};

const sendChange = async (
  deps: ConnectDeps,
  link: Link,
  outgoing: Omit<OutgoingMessage, "record">,
  options: SendOptions,
): Promise<DeliveryResult | null> => {
  const { change, stream } = outgoing;

  if (change.kind === "redaction") {
    return sendRedaction(deps, link, change.id, options);
  }

  const record = await readRecord(deps, link, stream, change);

  return record === null ? null : sendContent(deps, link, { ...outgoing, record }, options);
};

const deliverChange = async (
  deps: ConnectDeps,
  link: Link,
  outgoing: Omit<OutgoingMessage, "record">,
  options: SendOptions,
): Promise<void> => {
  const { streamId } = outgoing.stream;
  const { id, kind, seq } = outgoing.change;
  const result = await sendChange(deps, link, outgoing, options);

  if (result === null && kind === "post") {
    await recordWithheld(deps, link, outgoing.stream.streamId, outgoing.change);
  }

  if (result === null || result.isAccepted) {
    await advanceCursor(deps.db, link.id, streamId, seq);
  } else if (result.status === 413 || result.status === 422) {
    await rejectMessage(deps, link.id, { streamId, seq }, result.reason);
    options.logger(`[connect] ${link.id}: ${kind} of message ${id} rejected: ${result.reason}`);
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
  // Later changes wait for the next pass, so a busy channel can't hold back its threads.
  const changes = await listChanges(deps, link, stream, PAGE_SIZE);
  const last = changes.at(-1);

  if (last !== undefined) {
    // Read after the changes: an author is linked before their first message is stored, so a
    // received message is always recognised and never sent back.
    const remoteActors = await remoteIdsByActor(deps, link);

    const authors = await loadActors(deps, link.orgId, [
      ...new Set(changes.map((change) => change.actor_id)),
    ]);

    await mapInOrder(changes, async (change) => {
      const author = authors.get(change.actor_id);

      if (author !== undefined && !remoteActors.has(change.actor_id)) {
        await deliverChange(deps, link, { change, stream, author, remoteActors }, options);
      }
    });
  }

  // Also skips the numbers that nothing has anymore, so the stream doesn't stay pending forever.
  const hasMore = last !== undefined && changes.length === PAGE_SIZE;
  const doneSeq = hasMore ? last.seq : stream.lastSeq;

  await advanceCursor(deps.db, link.id, stream.streamId, doneSeq);

  if (hasMore) {
    await flushStream(deps, link, { ...stream, afterSeq: doneSeq }, options);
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
