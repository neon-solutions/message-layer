import type { JsonObject } from "../../core/schemas.js";
import { ValidationError } from "../../types.js";
import type { MessagePart, StreamType } from "../../types.js";
import type { Guard } from "./claims.js";
import { artifactLinkId } from "./received.js";
import type { WireMessage, WirePart } from "./schemas.js";
import { mapInOrder } from "./sequence.js";
import { digestOf } from "./signing.js";
import { findLocalId, isActive, isMember, remoteIdsByActor, remotePrincipal } from "./store.js";
import type { ConnectDeps, Link } from "./store.js";
import { toLine } from "./text.js";

export const MAX_NAME_LENGTH = 80;

export type Target = {
  readonly streamId: string;
  readonly streamType: StreamType;
};

/** The peer sent something this instance will never accept, so it must not retry. */
export class RejectedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RejectedError";
  }
}

/** The peer should try again once this instance's operator adds the connection's actor back. */
export class PausedError extends Error {
  constructor() {
    super("sharing is paused");
    this.name = "PausedError";
  }
}

export const authorName = (name: string): string => {
  const line = toLine(name, MAX_NAME_LENGTH);

  return line.length > 0 ? line : "unnamed";
};

export const assertNotPaused = async (deps: ConnectDeps, link: Link): Promise<void> => {
  if (!(await isActive(deps, link))) {
    throw new PausedError();
  }
};

export const assertNotRemoved = async (deps: ConnectDeps, link: Link, actorId: string): Promise<void> => {
  if (!(await isMember(deps, link, actorId))) {
    throw new RejectedError("author was removed from the channel");
  }
};

type Attachment = {
  readonly actorId: string;
  readonly target: Target;
  readonly part: Extract<WirePart, { readonly type: "artifact" }>;
  readonly remoteId: string;
  readonly guard: Guard;
};

/** Together, so that a file from a request that stopped here can still be found and deleted. */
const storeAndLink = async (
  deps: ConnectDeps,
  link: Link,
  input: Attachment & { readonly content: Buffer },
): Promise<string> => {
  const { filename, contentType } = input.part;

  const { id } = await deps.service.registerArtifact(
    remotePrincipal(link, input.actorId),
    { ...input.target, filename, contentType, content: input.content },
    {
      guard: async (tx, artifactId) => {
        await input.guard(tx);
        await tx.query(
          "INSERT INTO connect_links(connection_id,kind,remote_id,local_id) VALUES (?,'artifact',?,?)",
          [link.id, input.remoteId, artifactId],
        );
      },
    },
  );

  return id;
};

const storeAttachment = async (
  deps: ConnectDeps,
  link: Link,
  input: Attachment,
): Promise<MessagePart> => {
  const { filename, contentType } = input.part;
  const content = Buffer.from(input.part.content, "base64");

  try {
    const artifactId =
      (await findLocalId(deps, link.id, "artifact", input.remoteId)) ??
      (await storeAndLink(deps, link, { ...input, content }));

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

/** Stores the attachments, so it can take a while. */
export const buildParts = async (
  deps: ConnectDeps,
  link: Link,
  message: WireMessage,
  input: { readonly actorId: string; readonly target: Target; readonly guard: Guard },
): Promise<MessagePart[]> => {
  const readers = await mapInOrder(message.parts, async (part): Promise<PartReader> => {
    if (part.type !== "artifact") {
      return async (remoteActors) => toLocalPart(deps, link, part, remoteActors);
    }

    // By content rather than position, since an edit can put another file at the same position.
    const remoteId = artifactLinkId(message.id, digestOf(Buffer.from(JSON.stringify(part))));
    const stored = await storeAttachment(deps, link, { ...input, part, remoteId });

    return async () => stored;
  });

  // Storing attachments takes a while, so everyone's membership is read after it.
  await assertNotPaused(deps, link);
  await assertNotRemoved(deps, link, input.actorId);

  const remoteActors = await remoteIdsByActor(deps, link);

  const sender: JsonObject = {
    id: link.id,
    peer: link.peer.name,
    // Repeated in every part, so its length has to be bounded.
    author: { name: authorName(message.author.name), type: message.author.type },
  };

  const origin = message.revision > 0 ? { ...sender, revision: message.revision } : sender;

  return mapInOrder(readers, async (readPart): Promise<MessagePart> => {
    const { type, payload } = await readPart(remoteActors);

    return { type, payload: { ...payload, connect: origin } };
  });
};
