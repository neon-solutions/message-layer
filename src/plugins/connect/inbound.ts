import { Result, Schema } from "effect";
import { formatSchemaError } from "../../core/schemas.js";
import type { JsonObject } from "../../core/schemas.js";
import { PermissionError, ValidationError } from "../../types.js";
import type { MessagePart, StreamType } from "../../types.js";
import { decodeFirstSqlRow } from "../sql-decode.js";
import { DeliverySchema, IdRowSchema } from "./schemas.js";
import type { Delivery, WirePart } from "./schemas.js";
import { mapInOrder } from "./sequence.js";
import { digestOf, verifyDelivery } from "./signing.js";
import {
  findDelivered,
  findOrLink,
  findSharedMessage,
  idempotencyKey,
  isMember,
  remoteIdsByActor,
  remotePrincipal,
} from "./store.js";
import type { ConnectDeps, Link } from "./store.js";
import { readBody, toLine } from "./text.js";

const MAX_NAME_LENGTH = 80;
const MAX_TEXT_BODY_BYTES = 1024 * 1024;

type Target = {
  readonly streamId: string;
  readonly streamType: StreamType;
};

export type InboundOptions = {
  readonly links: ReadonlyMap<string, Link>;
  readonly publicKey: string;
  readonly maxArtifactBytes: number;
  /** Tells this instance's operator, since the peer only learns that it was refused. */
  readonly onRefused: (connectionId: string | null, reason: string) => void;
};

/** The peer sent something this instance will never accept, so it must not retry. */
class RejectedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RejectedError";
  }
}

/** The peer should try again once this instance's operator adds the connection's actor back. */
class PausedError extends Error {
  constructor() {
    super("sharing is paused");
    this.name = "PausedError";
  }
}

const failure = (status: number, code: string, message: string): Response =>
  Response.json({ error: message, code }, { status });

const authorName = (name: string): string => {
  const line = toLine(name, MAX_NAME_LENGTH);

  return line.length > 0 ? line : "unnamed";
};

const assertNotPaused = async (deps: ConnectDeps, link: Link): Promise<void> => {
  if (!(await isMember(deps, link, link.principal.actorId))) {
    throw new PausedError();
  }
};

const assertNotRemoved = async (deps: ConnectDeps, link: Link, actorId: string): Promise<void> => {
  if (!(await isMember(deps, link, actorId))) {
    throw new RejectedError("author was removed from the channel");
  }
};

const resolveAuthor = async (
  deps: ConnectDeps,
  link: Link,
  author: Delivery["message"]["author"],
): Promise<string> => {
  const actorId = await findOrLink(
    deps,
    { connectionId: link.id, kind: "actor", remoteId: author.id },
    async () => {
      const created = await deps.service.createActor(
        link.orgId,
        author.type,
        `${authorName(author.name)} (${link.peer.name})`,
      );

      await deps.service.addChannelMember(link.principal, link.channelId, created);

      return created;
    },
    async (created) => deps.service.removeChannelMember(link.principal, link.channelId, created),
  );

  await assertNotRemoved(deps, link, actorId);

  return actorId;
};

const findThread = async (
  deps: ConnectDeps,
  link: Link,
  parentMessageId: string,
): Promise<string | null> => {
  const { rows } = await deps.db.query(
    `SELECT id FROM threads WHERE org_id=? AND channel_id=? AND parent_message_id=? AND visibility=?
     ORDER BY created_at, id LIMIT 1`,
    [link.orgId, link.channelId, parentMessageId, link.visibility],
  );

  return decodeFirstSqlRow(IdRowSchema, rows, "threads")?.id ?? null;
};

/** Null for a message in the channel itself. */
const resolveParent = async (
  deps: ConnectDeps,
  link: Link,
  thread: Delivery["thread"],
): Promise<string | null> => {
  if (thread === undefined) {
    return null;
  }

  const parentId = await findSharedMessage(deps, link, thread);

  if (parentId === null) {
    throw new RejectedError("parent message is not shared");
  }

  return parentId;
};

const resolveTarget = async (
  deps: ConnectDeps,
  link: Link,
  actorId: string,
  parentId: string | null,
): Promise<Target> => {
  if (parentId === null) {
    return { streamId: link.channelId, streamType: "channel" };
  }

  const threadId = await findOrLink(
    deps,
    { connectionId: link.id, kind: "thread", remoteId: parentId },
    async () =>
      (await findThread(deps, link, parentId)) ??
      deps.service.createThread(
        remotePrincipal(link, actorId),
        link.channelId,
        parentId,
        link.visibility,
      ),
  );

  return { streamId: threadId, streamType: "thread" };
};

const storeAttachment = async (
  deps: ConnectDeps,
  link: Link,
  input: {
    readonly actorId: string;
    readonly target: Target;
    readonly part: Extract<WirePart, { readonly type: "artifact" }>;
    readonly remoteId: string;
  },
): Promise<MessagePart> => {
  const { filename, contentType } = input.part;
  const content = Buffer.from(input.part.content, "base64");
  const author = remotePrincipal(link, input.actorId);

  try {
    const artifactId = await findOrLink(
      deps,
      { connectionId: link.id, kind: "artifact", remoteId: input.remoteId },
      async () => {
        const artifact = await deps.service.registerArtifact(author, {
          ...input.target,
          filename,
          contentType,
          content,
        });

        return artifact.id;
      },
      async (created) => {
        await deps.service.deleteArtifact(author, created);
      },
    );

    return {
      type: "artifact",
      payload: { artifactId, filename, contentType, size: content.length },
    };
  } catch (error) {
    if (error instanceof ValidationError) {
      return { type: "text", payload: { text: `[attachment ${filename} refused]` } };
    }

    throw error;
  }
};

const toLocalPart = async (
  deps: ConnectDeps,
  link: Link,
  part: Exclude<WirePart, { readonly type: "artifact" }>,
  remoteActors: ReadonlyMap<string, string>,
): Promise<MessagePart> => {
  if (part.type === "text") {
    return { type: "text", payload: { text: part.text } };
  }

  const label = toLine(part.label, MAX_NAME_LENGTH);

  const isLocalMember =
    !remoteActors.has(part.actorId) && (await isMember(deps, link, part.actorId));

  return isLocalMember
    ? { type: "mention", payload: { actorId: part.actorId, label } }
    : { type: "text", payload: { text: `@${label}` } };
};

type PartReader = (remoteActors: ReadonlyMap<string, string>) => Promise<MessagePart>;

const acceptDelivery = async (
  deps: ConnectDeps,
  link: Link,
  delivery: Delivery,
): Promise<string> => {
  const { message } = delivery;

  await assertNotPaused(deps, link);

  // Before the author, so a refused reply doesn't add anyone to the channel.
  const parentId = await resolveParent(deps, link, delivery.thread);
  const actorId = await resolveAuthor(deps, link, message.author);
  const target = await resolveTarget(deps, link, actorId, parentId);

  const delivered = await findDelivered(deps, link, {
    streamId: target.streamId,
    actorId,
    remoteId: message.id,
  });

  if (delivered !== null) {
    return delivered;
  }

  const readers = await mapInOrder(
    message.parts,
    async (part, index): Promise<PartReader> => {
      if (part.type !== "artifact") {
        return async (remoteActors) => toLocalPart(deps, link, part, remoteActors);
      }

      const remoteId = `${message.id}:${index}`;
      const stored = await storeAttachment(deps, link, { actorId, target, part, remoteId });

      return async () => stored;
    },
  );

  // Storing attachments takes a while, so everyone's membership is read after it.
  await assertNotPaused(deps, link);
  await assertNotRemoved(deps, link, actorId);

  const remoteActors = await remoteIdsByActor(deps, link);

  const origin: JsonObject = {
    id: link.id,
    peer: link.peer.name,
    // Repeated in every part, so its length has to be bounded.
    author: { name: authorName(message.author.name), type: message.author.type },
  };

  const parts = await mapInOrder(readers, async (readPart): Promise<MessagePart> => {
    const { type, payload } = await readPart(remoteActors);

    return { type, payload: { ...payload, connect: origin } };
  });

  const appended = await deps.service.appendMessage(remotePrincipal(link, actorId), {
    ...target,
    parts,
    idempotencyKey: idempotencyKey(link.id, message.id),
    autoRequestOnDeny: false,
  });

  return appended.messageId;
};

const authenticate = (
  request: Request,
  options: InboundOptions,
): { readonly link: Link; readonly digest: string } | null => {
  const id = request.headers.get("x-connect-id") ?? "";
  const link = options.links.get(id);
  const digest = request.headers.get("x-connect-digest") ?? "";

  if (link === undefined) {
    options.onRefused(null, `unknown connection id "${toLine(id, MAX_NAME_LENGTH)}"`);

    return null;
  }

  const isValid = verifyDelivery(
    {
      connectionId: link.id,
      recipientPublicKey: options.publicKey,
      timestamp: request.headers.get("x-connect-timestamp") ?? "",
      digest,
    },
    request.headers.get("x-connect-signature") ?? "",
    link.peerKey,
  );

  if (!isValid) {
    options.onRefused(
      link.id,
      `the signature doesn't match peer.publicKey and this instance's key, or a clock is wrong`,
    );

    return null;
  }

  return { link, digest };
};

const attachmentBytes = (delivery: Delivery): number =>
  delivery.message.parts.reduce(
    (total, part) =>
      total + (part.type === "artifact" ? Buffer.byteLength(part.content, "base64") : 0),
    0,
  );

const readDelivery = async (
  request: Request,
  digest: string,
  maxArtifactBytes: number,
): Promise<Delivery | Response> => {
  const maxBodyBytes = Math.ceil((maxArtifactBytes * 4) / 3) + MAX_TEXT_BODY_BYTES;
  const body = await readBody(request.body, maxBodyBytes);

  if (body === null) {
    return failure(413, "TOO_LARGE", `body is over ${maxBodyBytes} bytes`);
  }

  if (digestOf(body) !== digest) {
    return failure(401, "UNAUTHORIZED", "body does not match the signed digest");
  }

  const decoded = Schema.decodeResult(Schema.fromJsonString(DeliverySchema))(body.toString("utf8"));

  if (Result.isFailure(decoded)) {
    return failure(422, "REJECTED", `invalid delivery: ${formatSchemaError(decoded.failure)}`);
  }

  if (attachmentBytes(decoded.success) > maxArtifactBytes) {
    return failure(413, "TOO_LARGE", `attachments are over ${maxArtifactBytes} bytes`);
  }

  return decoded.success;
};

export const receiveDelivery = async (
  deps: ConnectDeps,
  request: Request,
  options: InboundOptions,
): Promise<Response> => {
  if (request.method !== "POST") {
    return failure(405, "METHOD_NOT_ALLOWED", "use POST");
  }

  const sender = authenticate(request, options);

  if (sender === null) {
    return failure(401, "UNAUTHORIZED", "unknown connection or invalid signature");
  }

  const delivery = await readDelivery(request, sender.digest, options.maxArtifactBytes);

  if (delivery instanceof Response) {
    return delivery;
  }

  try {
    return Response.json({ messageId: await acceptDelivery(deps, sender.link, delivery) });
  } catch (error) {
    if (error instanceof PausedError) {
      return failure(403, "PAUSED", error.message);
    }

    if (
      error instanceof RejectedError ||
      error instanceof PermissionError ||
      error instanceof ValidationError
    ) {
      return failure(422, "REJECTED", error.message);
    }

    throw error;
  }
};
