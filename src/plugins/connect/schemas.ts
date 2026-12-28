import { Effect, Schema } from "effect";
import { ActorTypeSchema, StreamTypeSchema, VisibilitySchema } from "../../core/schemas.js";

export const CONNECT_SCHEMA_SQL: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS connect_connections (
    id TEXT PRIMARY KEY,
    org_id TEXT NOT NULL,
    channel_id TEXT NOT NULL UNIQUE,
    shared_after_seq INTEGER NOT NULL,
    rejected_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    last_error_at TEXT,
    lease_owner TEXT,
    lease_until TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE,
    FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE
  )`,
  `CREATE TABLE IF NOT EXISTS connect_cursors (
    connection_id TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    sent_seq INTEGER NOT NULL,
    PRIMARY KEY (connection_id, stream_id),
    FOREIGN KEY (connection_id) REFERENCES connect_connections(id)
      ON UPDATE CASCADE ON DELETE CASCADE
  )`,
  // The position of the last reply that was sent, whether or not the peer answered.
  "ALTER TABLE connect_cursors ADD COLUMN IF NOT EXISTS attempted_seq INTEGER",
  // kind 'actor': remote actor id -> local actor. kind 'thread': local parent message id -> local
  // thread. kind 'artifact': remote message id and content digest -> local artifact. Its
  // own id takes the digest's place once it is about to be deleted.
  `CREATE TABLE IF NOT EXISTS connect_links (
    connection_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('actor','thread','artifact')),
    remote_id TEXT NOT NULL,
    local_id TEXT NOT NULL,
    PRIMARY KEY (connection_id, kind, remote_id),
    FOREIGN KEY (connection_id) REFERENCES connect_connections(id)
      ON UPDATE CASCADE ON DELETE CASCADE
  )`,
  // Replies the peer never got, because their parent was redacted before they were sent.
  `CREATE TABLE IF NOT EXISTS connect_withheld (
    connection_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    PRIMARY KEY (connection_id, message_id),
    FOREIGN KEY (connection_id) REFERENCES connect_connections(id)
      ON UPDATE CASCADE ON DELETE CASCADE
  )`,
  // The peer's messages that a request is working on, and those redacted before they arrived.
  `CREATE TABLE IF NOT EXISTS connect_receiving (
    connection_id TEXT NOT NULL,
    remote_id TEXT NOT NULL,
    claimed_by TEXT,
    claimed_until TEXT,
    redacted INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (connection_id, remote_id),
    FOREIGN KEY (connection_id) REFERENCES connect_connections(id)
      ON UPDATE CASCADE ON DELETE CASCADE
  )`,
];

export const ConnectConnectionSchema = Schema.Struct({
  id: Schema.NonEmptyString,
  channelId: Schema.NonEmptyString,
  peer: Schema.Struct({
    name: Schema.NonEmptyString,
    url: Schema.NonEmptyString,
    publicKey: Schema.NonEmptyString,
  }),
});

/** One shared channel. Both instances use the same `id`. */
export type ConnectConnection = typeof ConnectConnectionSchema.Type;

const WirePartSchema = Schema.Union([
  Schema.Struct({ type: Schema.Literal("text"), text: Schema.String }),
  Schema.Struct({
    type: Schema.Literal("mention"),
    actorId: Schema.NonEmptyString,
    label: Schema.String,
  }),
  Schema.Struct({
    type: Schema.Literal("artifact"),
    filename: Schema.NonEmptyString,
    contentType: Schema.NonEmptyString,
    content: Schema.String,
  }),
]);

export type WirePart = typeof WirePartSchema.Type;

/** Ids are only unique per instance, so the id alone doesn't say which message is meant. */
const ThreadParentSchema = Schema.Struct({
  /** The id on the instance where the parent was written. */
  parentMessageId: Schema.NonEmptyString,
  parentFrom: Schema.Literals(["sender", "recipient"]),
});

export type ThreadParent = typeof ThreadParentSchema.Type;

/** Every part is stored as a row with its origin, so a small body must not become many large rows. */
const MAX_PARTS = 1000;

const WireMessageSchema = Schema.Struct({
  id: Schema.NonEmptyString,
  author: Schema.Struct({
    id: Schema.NonEmptyString,
    name: Schema.NonEmptyString,
    type: ActorTypeSchema,
  }),
  parts: Schema.Array(WirePartSchema).check(Schema.isMinLength(1), Schema.isMaxLength(MAX_PARTS)),
  /** Grows with every edit. Zero for a message that was never edited. */
  revision: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)).pipe(
    Schema.withDecodingDefaultKey(Effect.succeed(0)),
  ),
});

export type WireMessage = typeof WireMessageSchema.Type;

const PostDeliverySchema = Schema.Struct({
  message: WireMessageSchema,
  thread: Schema.optional(ThreadParentSchema),
});

export type PostDelivery = typeof PostDeliverySchema.Type;

const EditDeliverySchema = Schema.Struct({ edit: WireMessageSchema });

const RedactionDeliverySchema = Schema.Struct({
  redaction: Schema.Struct({ id: Schema.NonEmptyString }),
});

export const DeliverySchema = Schema.Union([
  PostDeliverySchema,
  EditDeliverySchema,
  RedactionDeliverySchema,
]);

export type Delivery = typeof DeliverySchema.Type;

/** Null when this instance doesn't have the message that an edit or a redaction is for, or got its redaction first. */
export const ReceiptSchema = Schema.Struct({ messageId: Schema.NullOr(Schema.NonEmptyString) });

export const ChangeRowSchema = Schema.Struct({
  seq: Schema.Finite,
  kind: Schema.Literals(["post", "edit", "redaction"]),
  id: Schema.String,
  actor_id: Schema.String,
  stream_seq: Schema.Finite,
  revision: Schema.Finite,
});

export const ReceivedRowSchema = Schema.Struct({
  id: Schema.String,
  actor_id: Schema.String,
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  redacted: Schema.Finite,
  payload_json: Schema.NullOr(Schema.String),
});

export const ClaimRowSchema = Schema.Struct({ redacted: Schema.Finite });

export const OriginSchema = Schema.Struct({
  connect: Schema.Struct({ revision: Schema.optional(Schema.Finite) }),
});

export const ConnectionRowSchema = Schema.Struct({
  id: Schema.String,
  org_id: Schema.String,
  channel_id: Schema.String,
  visibility: VisibilitySchema,
});

export const LocalIdRowSchema = Schema.Struct({ local_id: Schema.String });

export const ActorLinkRowSchema = Schema.Struct({
  local_id: Schema.String,
  remote_id: Schema.String,
});

export const RetiredArtifactRowSchema = Schema.Struct({
  ...ActorLinkRowSchema.fields,
  created_by_actor_id: Schema.String,
});

export const IdRowSchema = Schema.Struct({ id: Schema.String });

export const ActorRowSchema = Schema.Struct({
  id: Schema.String,
  type: ActorTypeSchema,
  display_name: Schema.String,
});

export const PendingStreamRowSchema = Schema.Struct({
  stream_id: Schema.String,
  stream_type: StreamTypeSchema,
  parent_message_id: Schema.NullOr(Schema.String),
  parent_from: Schema.NullOr(ThreadParentSchema.fields.parentFrom),
  after_seq: Schema.Finite,
  last_seq: Schema.Finite,
});

export const StatusRowSchema = Schema.Struct({
  id: Schema.String,
  rejected_count: Schema.Finite,
  last_error: Schema.NullOr(Schema.String),
  last_error_at: Schema.NullOr(Schema.String),
});
