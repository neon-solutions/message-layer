import { Effect, Schema } from "effect";
import {
  ActorTypeSchema,
  EventTypeSchema,
  JsonRecordSchema,
  MessagePartTypeSchema,
  NotificationLevelSchema,
  StreamTypeSchema,
  UnreadWatermarkSchema,
  VisibilitySchema,
} from "../core/schemas.js";

const NullableString = Schema.NullOr(Schema.String);
const NullableFinite = Schema.NullOr(Schema.Finite);
const NullableActorType = Schema.NullOr(ActorTypeSchema);
const NullableStreamType = Schema.NullOr(StreamTypeSchema);
const NullableVisibility = Schema.NullOr(VisibilitySchema);

/** Null from a server without notification levels, too. */
const NullableLevel = Schema.NullOr(NotificationLevelSchema).pipe(
  Schema.withDecodingDefaultKey(Effect.succeed(null)),
);

export const ActorSchema = Schema.Struct({
  actorId: Schema.String,
  displayName: Schema.String,
  actorType: ActorTypeSchema,
  createdAt: Schema.String,
});

export const OrgMemberSchema = Schema.Struct({
  actorId: Schema.String,
  displayName: Schema.String,
  actorType: Schema.String,
  role: Schema.String,
});

export const ChannelSchema = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  visibility: VisibilitySchema,
  notificationLevel: NullableLevel,
});

export const ChannelMemberSchema = Schema.Struct({
  actorId: Schema.String,
  role: Schema.String,
  createdAt: Schema.String,
});

export const ThreadSchema = Schema.Struct({
  id: Schema.String,
  parentMessageId: Schema.String,
  visibility: VisibilitySchema,
  notificationLevel: NullableLevel,
});

export const GrantRecordSchema = Schema.Struct({
  grantId: Schema.String,
  actorId: Schema.String,
  resourceType: Schema.String,
  resourceId: NullableString,
  capability: Schema.String,
  expiresAt: NullableString,
  maxUses: NullableFinite,
  usesCount: Schema.Finite,
  remainingUses: NullableFinite,
  constraints: JsonRecordSchema,
  createdAt: Schema.String,
  createdByActorId: Schema.String,
});

const PermissionStatusSchema = Schema.Literals(["open", "approved", "denied"]);

export const PermissionRequestSchema = Schema.Struct({
  requestId: Schema.String,
  actorId: Schema.String,
  action: Schema.String,
  resourceType: Schema.String,
  resourceId: NullableString,
  context: JsonRecordSchema,
  createdAt: Schema.String,
  status: Schema.optional(PermissionStatusSchema),
  resolvedAt: Schema.optional(NullableString),
  grantId: Schema.optional(NullableString),
});

export const PermissionRequestRecordSchema = Schema.Struct({
  requestId: Schema.String,
  actorId: Schema.String,
  action: Schema.String,
  resourceType: Schema.String,
  resourceId: NullableString,
  status: PermissionStatusSchema,
  context: JsonRecordSchema,
  createdAt: Schema.String,
  resolvedAt: NullableString,
  grantId: NullableString,
});

export const RegisteredCommandSchema = Schema.Struct({
  id: Schema.String,
  orgId: Schema.String,
  channelId: NullableString,
  name: Schema.String,
  ownerActorId: Schema.String,
  description: NullableString,
  argsSchema: JsonRecordSchema,
  status: Schema.Literals(["pending", "active", "disabled"]),
  permissionRequestId: NullableString,
  createdAt: Schema.String,
});

export const ArtifactRecordSchema = Schema.Struct({
  id: Schema.String,
  orgId: Schema.String,
  streamId: Schema.String,
  streamType: StreamTypeSchema,
  filename: Schema.String,
  contentType: Schema.String,
  size: Schema.Finite,
  sha256: Schema.String,
  storageKind: Schema.String,
  createdByActorId: Schema.String,
  createdAt: Schema.String,
  deleted: Schema.Boolean,
});

export const MessageRecordPartSchema = Schema.Struct({
  index: Schema.Finite,
  type: MessagePartTypeSchema,
  payload: JsonRecordSchema,
});

export const MessageRecordSchema = Schema.Struct({
  id: Schema.String,
  streamSeq: Schema.Finite,
  actorId: Schema.String,
  createdAt: Schema.String,
  redacted: Schema.Boolean,
  redactedAt: NullableString,
  // Servers before 0.4.0 don't send it.
  editedAt: NullableString.pipe(Schema.withDecodingDefaultKey(Effect.succeed(null))),
  parts: Schema.Array(MessageRecordPartSchema).pipe(Schema.mutable),
});

export const QueriedMessageRecordSchema = Schema.Struct({
  ...MessageRecordSchema.fields,
  streamId: Schema.String,
  streamType: StreamTypeSchema,
  channelId: Schema.String,
});

export const QueryMessagesResponseSchema = Schema.Struct({
  messages: Schema.Array(QueriedMessageRecordSchema),
  nextCursor: NullableString,
  hasMore: Schema.Boolean,
});

export const UnreadStreamSummarySchema = Schema.Struct({
  streamId: Schema.String,
  streamType: StreamTypeSchema,
  channelId: Schema.String,
  unreadCount: Schema.Finite,
  cursorSeq: Schema.Finite,
  latestSeq: Schema.Finite,
  latestCreatedAt: Schema.String,
});

export const UnreadSummaryResponseSchema = Schema.Struct({
  unread: UnreadWatermarkSchema,
  totalUnread: Schema.Finite,
  totalStreams: Schema.Finite,
  streams: Schema.Array(UnreadStreamSummarySchema),
});

export const StreamEventSchema = Schema.Struct({
  type: Schema.String,
  streamSeq: NullableFinite,
  createdAt: Schema.String,
  payload: JsonRecordSchema,
});

export const NotifiedEventsSchema = Schema.Struct({
  events: Schema.Array(StreamEventSchema),
  lastSeq: Schema.Finite,
  notificationLevel: NotificationLevelSchema,
});

const NotificationSettingSchema = Schema.Struct({
  streamId: NullableString,
  level: NotificationLevelSchema,
  updatedAt: Schema.String,
});

export const NotificationSettingsSchema = Schema.Struct({
  settings: Schema.Array(NotificationSettingSchema),
  defaults: Schema.Array(
    Schema.Struct({
      ...NotificationSettingSchema.fields,
      actorType: NullableActorType,
      updatedByActorId: Schema.String,
    }),
  ),
});

export const EffectiveNotificationLevelSchema = Schema.Struct({
  level: NotificationLevelSchema,
  source: Schema.NullOr(
    Schema.Struct({
      type: Schema.Literals(["setting", "default"]),
      streamId: NullableString,
      actorType: NullableActorType,
    }),
  ),
});

export const CursorSchema = Schema.Struct({
  lastSeenSeq: Schema.Finite,
  lastAckSeq: Schema.Finite,
  updatedAt: Schema.String,
});

export const MessageVersionSchema = Schema.Struct({
  parts: Schema.Array(MessageRecordPartSchema).pipe(Schema.mutable),
  writtenAt: Schema.String,
  replacedAt: Schema.String,
  replacedSeq: Schema.Finite,
});

export const AuditRowSchema = Schema.Struct({
  id: Schema.String,
  eventType: EventTypeSchema,
  payload: JsonRecordSchema,
  prevHash: NullableString,
  eventHash: Schema.String,
  createdAt: Schema.String,
});

export const MemoryUnitSchema = Schema.Struct({
  id: Schema.String,
  orgId: Schema.String,
  sourceStreamId: Schema.String,
  sourceStreamType: StreamTypeSchema,
  sourceVisibility: VisibilitySchema,
  canonicalText: Schema.String,
  summary: Schema.String,
  keywords: Schema.Array(Schema.String),
  createdByActorId: Schema.String,
  sourceMessageIds: Schema.Array(Schema.String),
  promoted: Schema.Boolean,
  promotedAt: NullableString,
  promotedByActorId: NullableString,
  promotionSummary: NullableString,
  createdAt: Schema.String,
  updatedAt: Schema.String,
});

export const MemoryHitSchema = Schema.Struct({
  unit: MemoryUnitSchema,
  score: Schema.Finite,
  highlights: Schema.Array(Schema.String),
});

export const SearchEntityTypeSchema = Schema.Literals([
  "actor",
  "channel",
  "thread",
  "message",
  "memory",
]);

export const SearchHitSchema = Schema.Struct({
  documentId: Schema.String,
  entityType: SearchEntityTypeSchema,
  entityId: Schema.String,
  score: Schema.Finite,
  title: Schema.String,
  snippet: Schema.String,
  highlights: Schema.Array(Schema.String),
  sourceStreamId: NullableString,
  sourceStreamType: NullableStreamType,
  sourceVisibility: NullableVisibility,
  promoted: Schema.Boolean,
  actorType: NullableActorType,
  metadata: JsonRecordSchema,
  updatedAt: Schema.String,
});

export const SearchSuggestionSchema = Schema.Struct({
  entityType: SearchEntityTypeSchema,
  entityId: Schema.String,
  label: Schema.String,
  actorType: NullableActorType,
});

export const WebhookSubscriptionSchema = Schema.Struct({
  id: Schema.String,
  orgId: Schema.String,
  actorId: Schema.String,
  endpoint: Schema.String,
  eventTypes: Schema.Array(Schema.String),
  streamId: NullableString,
  notificationLevel: NullableLevel,
  enabled: Schema.Boolean,
  createdAt: Schema.String,
});

export const ResolvePermissionRequestResultSchema = Schema.Struct({
  ok: Schema.Literal(true),
  status: PermissionStatusSchema,
  grantId: NullableString,
  commandId: NullableString,
});

export const AppendMessageWireResponseSchema = Schema.Struct({
  ok: Schema.optional(Schema.Boolean),
  messageId: Schema.optional(Schema.String),
  streamSeq: Schema.optional(Schema.Finite),
  denied: Schema.optional(Schema.Boolean),
  requestId: Schema.optional(Schema.String),
  permissionRequestId: Schema.optional(Schema.String),
  capability: Schema.optional(Schema.String),
});

export const WebSocketEventSchema = Schema.Struct({
  type: Schema.String,
  orgId: Schema.String,
  streamId: NullableString,
  payload: JsonRecordSchema,
  streamSeq: NullableFinite,
  createdAt: Schema.String,
});

export const WebSocketFrameSchema = Schema.Struct({
  type: Schema.String,
  event: Schema.optional(WebSocketEventSchema),
  error: Schema.optional(Schema.String),
});

/** What the server says about a refused request, as an HTTP body or in a WebSocket frame. */
export const RefusalSchema = Schema.Struct({
  error: Schema.String,
  code: Schema.optional(Schema.String),
  capability: Schema.optional(NullableString),
  resourceType: Schema.optional(NullableString),
  resourceId: Schema.optional(NullableString),
});

export const EventFrameSchema = Schema.Struct({
  type: Schema.Literal("event"),
  event: WebSocketEventSchema,
});

export const ErrorFrameSchema = Schema.Struct({
  type: Schema.Literal("error"),
  ...RefusalSchema.fields,
});

export const DomainEventWireSchema = Schema.Struct({
  orgId: Schema.String,
  streamId: NullableString,
  streamSeq: NullableFinite,
  type: EventTypeSchema,
  payload: JsonRecordSchema,
  createdAt: Schema.optional(Schema.String),
});

export const WebhookDeliveryEnvelopeSchema = Schema.Struct({
  deliveryId: Schema.String,
  subscriptionId: Schema.String,
  event: DomainEventWireSchema,
});
