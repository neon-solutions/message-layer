import { Option, Result, Schema } from "effect";
import { formatSchemaError } from "../../core/schemas.js";
import { PermissionError, ValidationError } from "../../types.js";
import { decodeFirstSqlRow } from "../sql-decode.js";
import {
  MAX_NAME_LENGTH,
  PausedError,
  RejectedError,
  assertNotPaused,
  assertNotRemoved,
  authorName,
  buildParts,
} from "./inbound-parts.js";
import type { Target } from "./inbound-parts.js";
import { withClaim } from "./claims.js";
import type { Claim } from "./claims.js";
import { findDelivered, findReceived, retireArtifacts, unlinkArtifact } from "./received.js";
import type { Received } from "./received.js";
import { DeliverySchema, IdRowSchema, OriginSchema } from "./schemas.js";
import type { Delivery, PostDelivery, WireMessage, WirePart } from "./schemas.js";
import { mapInOrder } from "./sequence.js";
import { digestOf, verifyDelivery } from "./signing.js";
import {
  BusyError,
  findOrLink,
  findSharedMessage,
  idempotencyKey,
  remotePrincipal,
} from "./store.js";
import type { ConnectDeps, Guard, Link } from "./store.js";
import { readBody, toLine } from "./text.js";

const MAX_TEXT_BODY_BYTES = 1024 * 1024;

export type InboundOptions = {
  readonly links: ReadonlyMap<string, Link>;
  readonly publicKey: string;
  readonly maxArtifactBytes: number;
  /** Tells this instance's operator, since the peer only learns that it was refused. */
  readonly onRefused: (connectionId: string | null, reason: string) => void;
};

const failure = (status: number, code: string, message: string): Response =>
  Response.json({ error: message, code }, { status });

const resolveAuthor = async (
  deps: ConnectDeps,
  link: Link,
  author: WireMessage["author"],
): Promise<string> => {
  const actorId = await findOrLink(
    deps,
    { connectionId: link.id, kind: "actor", remoteId: author.id },
    {
      create: async () => {
        const created = await deps.service.createActor(
          link.orgId,
          author.type,
          `${authorName(author.name)} (${link.peer.name})`,
        );

        await deps.service.addChannelMember(link.principal, link.channelId, created);

        return created;
      },
      discard: async (created) =>
        deps.service.removeChannelMember(link.principal, link.channelId, created),
    },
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
  thread: PostDelivery["thread"],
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
    {
      create: async () =>
        (await findThread(deps, link, parentId)) ??
        deps.service.createThread(
          remotePrincipal(link, actorId),
          link.channelId,
          parentId,
          link.visibility,
        ),
    },
  );

  return { streamId: threadId, streamType: "thread" };
};

const acceptPost = async (
  deps: ConnectDeps,
  link: Link,
  delivery: PostDelivery,
  claim: Claim,
): Promise<string | null> => {
  const { message } = delivery;

  if (claim.isRedacted) {
    return null;
  }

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

  const { guard } = claim;
  const parts = await buildParts(deps, link, message, { actorId, target, guard });

  const appended = await deps.service.appendMessage(
    remotePrincipal(link, actorId),
    {
      ...target,
      parts,
      idempotencyKey: idempotencyKey(link.id, message.id),
      autoRequestOnDeny: false,
    },
    { guard },
  );

  return appended.messageId;
};

/** Runs again when a retry finds the change already applied, since the host may have stopped here. */
const deleteDroppedAttachments = async (
  deps: ConnectDeps,
  link: Link,
  message: { readonly id: string | null; readonly remoteId: string },
  { guard }: Claim,
): Promise<void> => {
  const dropped = await retireArtifacts(deps, link, message, guard);

  await mapInOrder(dropped, async (artifact) => {
    await deps.service.deleteArtifact(
      remotePrincipal(link, artifact.created_by_actor_id),
      artifact.local_id,
    );
    await unlinkArtifact(deps, link, artifact.remote_id);
  });
};

const decodeOrigin = Schema.decodeUnknownOption(Schema.fromJsonString(OriginSchema));

const revisionOf = (received: Received): number =>
  Option.getOrUndefined(decodeOrigin(received.payload_json))?.connect.revision ?? 0;

const applyEdit = async (
  deps: ConnectDeps,
  link: Link,
  { received, edit, guard }: {
    readonly received: Received;
    readonly edit: WireMessage;
    readonly guard: Guard;
  },
): Promise<void> => {
  const { actor_id: actorId, stream_id: streamId, stream_type: streamType } = received;

  await assertNotRemoved(deps, link, actorId);

  const target: Target = { streamId, streamType };
  const parts = await buildParts(deps, link, edit, { actorId, target, guard });

  await deps.service.editMessage(remotePrincipal(link, actorId), received.id, parts, { guard });
};

/** Null when this instance doesn't have the message, for example because it refused it. */
const acceptEdit = async (
  deps: ConnectDeps,
  link: Link,
  edit: WireMessage,
  claim: Claim,
): Promise<string | null> => {
  const received = await findReceived(deps, link, edit.id);

  if (received === null) {
    return null;
  }

  try {
    // A retry can arrive after a newer version, and a moderator here may have redacted the message.
    if (received.redacted === 0 && edit.revision > revisionOf(received)) {
      await applyEdit(deps, link, { received, edit, guard: claim.guard });
    }
  } finally {
    // Also after a refused edit, whose own attachments are then in no version.
    await deleteDroppedAttachments(deps, link, { id: received.id, remoteId: edit.id }, claim);
  }

  return received.id;
};

/** Applies even if the author was removed from the channel, since it only takes content away. */
const acceptRedaction = async (
  deps: ConnectDeps,
  link: Link,
  remoteId: string,
  claim: Claim,
): Promise<string | null> => {
  const received = await findReceived(deps, link, remoteId);

  if (received === null) {
    await claim.markRedacted();
    // A post that didn't get to the end may have stored some already.
    await deleteDroppedAttachments(deps, link, { id: null, remoteId }, claim);

    return null;
  }

  await deps.service.redactMessage(remotePrincipal(link, received.actor_id), received.id);
  await deleteDroppedAttachments(deps, link, { id: received.id, remoteId }, claim);

  return received.id;
};

const acceptDelivery = async (
  deps: ConnectDeps,
  link: Link,
  delivery: Delivery,
): Promise<string | null> => {
  await assertNotPaused(deps, link);

  if ("message" in delivery) {
    return withClaim(deps, link, delivery.message.id, async (claim) =>
      acceptPost(deps, link, delivery, claim),
    );
  }

  if ("edit" in delivery) {
    return withClaim(deps, link, delivery.edit.id, async (claim) =>
      acceptEdit(deps, link, delivery.edit, claim),
    );
  }

  return withClaim(deps, link, delivery.redaction.id, async (claim) =>
    acceptRedaction(deps, link, delivery.redaction.id, claim),
  );
};

const contentOf = (delivery: Delivery): readonly WirePart[] => {
  if ("message" in delivery) {
    return delivery.message.parts;
  }

  return "edit" in delivery ? delivery.edit.parts : [];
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
  contentOf(delivery).reduce(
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

    if (error instanceof BusyError) {
      return failure(503, "BUSY", error.message);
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
