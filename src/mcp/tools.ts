import { Schema } from "effect";
import { Tool, Toolkit } from "effect/ai";
import {
  ActorTypeSchema,
  JsonRecordSchema,
  MessagePartTypeSchema,
  NonNegativeIntSchema,
  NotificationLevelSchema,
  PermissionRequestStatusSchema,
  PositiveIntSchema,
  StreamTypeSchema,
  VisibilitySchema,
} from "../core/schemas.js";
import { CurrentPrincipal, McpToolError } from "./principal.js";

const NullableString = Schema.NullOr(Schema.String);

const ChannelSummarySchema = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  visibility: VisibilitySchema,
  notificationLevel: Schema.NullOr(NotificationLevelSchema),
  createdByActorId: Schema.String,
  createdAt: Schema.String,
});

const ThreadSummarySchema = Schema.Struct({
  id: Schema.String,
  parentMessageId: Schema.String,
  visibility: VisibilitySchema,
  notificationLevel: Schema.NullOr(NotificationLevelSchema),
  createdByActorId: Schema.String,
  createdAt: Schema.String,
});

const newStreamLevel = (kind: "channel" | "thread") =>
  Schema.optional(NotificationLevelSchema).annotate({
    description: `What the ${kind} notifies its readers of, unless they choose otherwise. Use none for a log nobody has to follow.`,
  });

const MessagePartRecordSchema = Schema.Struct({
  index: Schema.Finite,
  type: MessagePartTypeSchema,
  payload: JsonRecordSchema,
});

const MessageRecordSchema = Schema.Struct({
  id: Schema.String,
  streamSeq: Schema.Finite,
  actorId: Schema.String,
  createdAt: Schema.String,
  redacted: Schema.Boolean,
  redactedAt: NullableString,
  editedAt: NullableString,
  parts: Schema.Array(MessagePartRecordSchema),
});

const CursorRecordSchema = Schema.Struct({
  lastSeenSeq: Schema.Finite,
  lastAckSeq: Schema.Finite,
  updatedAt: Schema.String,
});

const ActorSummarySchema = Schema.Struct({
  actorId: Schema.String,
  actorType: ActorTypeSchema,
  displayName: Schema.String,
  createdAt: Schema.String,
});

const OpenPermissionRequestSchema = Schema.Struct({
  requestId: Schema.String,
  actorId: Schema.String,
  action: Schema.String,
  resourceType: Schema.String,
  resourceId: NullableString,
  context: JsonRecordSchema,
  createdAt: Schema.String,
});

const ResolvePermissionRequestResultSchema = Schema.Struct({
  status: PermissionRequestStatusSchema,
  grantId: NullableString,
  commandId: NullableString,
});

export const WhoAmITool = Tool.make("whoami", {
  description: "Return the authenticated caller principal (actorId, orgId, scopes, provider).",
  parameters: Tool.EmptyParams,
  success: Schema.Struct({
    actorId: Schema.String,
    orgId: Schema.String,
    scopes: Schema.Array(Schema.String),
    provider: Schema.String,
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const ListChannelsTool = Tool.make("list_channels", {
  description: "List channels visible to the authenticated caller in their organization.",
  parameters: Tool.EmptyParams,
  success: Schema.Struct({
    channels: Schema.Array(ChannelSummarySchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const CreateChannelTool = Tool.make("create_channel", {
  description: "Create a new channel in the organization.",
  parameters: Schema.Struct({
    name: Schema.NonEmptyString,
    visibility: Schema.optional(VisibilitySchema),
    notificationLevel: newStreamLevel("channel"),
  }),
  success: Schema.Struct({
    channelId: Schema.String,
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Destructive, false);

export const ListThreadsTool = Tool.make("list_threads", {
  description: "List visible threads inside a channel.",
  parameters: Schema.Struct({
    channelId: Schema.NonEmptyString,
  }),
  success: Schema.Struct({
    threads: Schema.Array(ThreadSummarySchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const CreateThreadTool = Tool.make("create_thread", {
  description: "Create a thread anchored on an existing message in a channel.",
  parameters: Schema.Struct({
    channelId: Schema.NonEmptyString,
    parentMessageId: Schema.NonEmptyString,
    visibility: Schema.optional(VisibilitySchema),
    notificationLevel: newStreamLevel("thread"),
  }),
  success: Schema.Struct({
    threadId: Schema.String,
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Destructive, false);

export const ListMessagesTool = Tool.make("list_messages", {
  description: "Read messages from a channel or thread stream, optionally after a sequence number.",
  parameters: Schema.Struct({
    streamId: Schema.NonEmptyString,
    streamType: Schema.optional(StreamTypeSchema),
    afterSeq: Schema.optional(NonNegativeIntSchema),
    limit: Schema.optional(PositiveIntSchema),
  }),
  success: Schema.Struct({
    messages: Schema.Array(MessageRecordSchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const PostMessageTool = Tool.make("post_message", {
  description:
    "Append a message to a channel or thread stream. Reuse the same idempotencyKey when retrying to avoid duplicate messages. If the caller lacks permission and autoRequestOnDeny is enabled, creates a permission request instead.",
  parameters: Schema.Struct({
    streamId: Schema.NonEmptyString,
    streamType: Schema.optional(StreamTypeSchema),
    text: Schema.NonEmptyString,
    metadata: Schema.optional(JsonRecordSchema),
    idempotencyKey: Schema.NonEmptyString,
    autoRequestOnDeny: Schema.optional(Schema.Boolean),
  }),
  success: Schema.Struct({
    status: Schema.Literals(["appended", "pending_approval"]),
    messageId: Schema.optional(Schema.String),
    streamSeq: Schema.optional(Schema.Finite),
    idempotent: Schema.optional(Schema.Boolean),
    requestId: Schema.optional(Schema.String),
    capability: Schema.optional(Schema.String),
    resourceType: Schema.optional(StreamTypeSchema),
    resourceId: Schema.optional(Schema.String),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Destructive, false);

export const EditMessageTool = Tool.make("edit_message", {
  description:
    "Replace the whole content of one of the caller's own messages with new text, attachments and mentions included. Readers see the latest version, marked with editedAt. Redacted messages and messages with a command can't be edited.",
  parameters: Schema.Struct({
    messageId: Schema.NonEmptyString,
    text: Schema.NonEmptyString,
    metadata: Schema.optional(JsonRecordSchema),
  }),
  success: Schema.Struct({
    ok: Schema.Literal(true),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, true);

export const RedactMessageTool = Tool.make("redact_message", {
  description:
    "Delete a message's content for every reader. The message stays in the stream as redacted. Works on the caller's own messages, and on others' with a moderation capability.",
  parameters: Schema.Struct({
    messageId: Schema.NonEmptyString,
    reason: Schema.optional(Schema.String),
  }),
  success: Schema.Struct({
    ok: Schema.Literal(true),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, true);

export const UpdateCursorTool = Tool.make("update_cursor", {
  description: "Update the caller's read and acknowledgment cursor on a stream.",
  parameters: Schema.Struct({
    streamId: Schema.NonEmptyString,
    lastSeenSeq: NonNegativeIntSchema,
    lastAckSeq: NonNegativeIntSchema,
  }),
  success: Schema.Struct({
    ok: Schema.Literal(true),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
})
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true);

export const GetCursorTool = Tool.make("get_cursor", {
  description: "Read the caller's current cursor position on a stream.",
  parameters: Schema.Struct({
    streamId: Schema.NonEmptyString,
  }),
  success: Schema.Struct({
    cursor: Schema.NullOr(CursorRecordSchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const ListMembersTool = Tool.make("list_members", {
  description: "List actors (humans, agents, apps) in the caller's organization.",
  parameters: Tool.EmptyParams,
  success: Schema.Struct({
    members: Schema.Array(ActorSummarySchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const ListPermissionRequestsTool = Tool.make("list_permission_requests", {
  description: "List open permission requests visible to the caller.",
  parameters: Schema.Struct({
    actorId: Schema.optional(Schema.NonEmptyString),
  }),
  success: Schema.Struct({
    requests: Schema.Array(OpenPermissionRequestSchema),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

export const ResolvePermissionRequestTool = Tool.make("resolve_permission_request", {
  description: "Approve or deny an open permission request.",
  parameters: Schema.Struct({
    requestId: Schema.NonEmptyString,
    approve: Schema.Boolean,
    expiresAt: Schema.optional(NullableString),
    maxUses: PositiveIntSchema.pipe(Schema.NullOr, Schema.optional),
    notes: Schema.optional(Schema.String),
  }),
  success: Schema.Struct({
    result: ResolvePermissionRequestResultSchema,
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
});

const LevelParameterSchema = Schema.NullOr(NotificationLevelSchema).annotate({
  description:
    "all: every event. mentions: messages that mention the actor or call one of its commands. none: nothing. null removes the setting.",
});

const LevelScopeSchema = Schema.optional(Schema.NonEmptyString).annotate({
  description: "A channel with its threads, or one thread. Defaults to the whole organization.",
});

export const GetNotificationSettingsTool = Tool.make("get_notification_settings", {
  description:
    "Show what the caller is notified of: its own settings, which go first, and the defaults of the organization, its channels and its threads. Its own setting for the thread, the channel or the organization decides, in this order, then a default in the same order. Without any it is all.",
  parameters: Tool.EmptyParams,
  success: Schema.Struct({
    settings: Schema.Array(
      Schema.Struct({
        streamId: NullableString,
        level: NotificationLevelSchema,
        updatedAt: Schema.String,
      }),
    ),
    defaults: Schema.Array(
      Schema.Struct({
        streamId: NullableString,
        actorType: Schema.NullOr(ActorTypeSchema),
        level: NotificationLevelSchema,
        updatedByActorId: Schema.String,
        updatedAt: Schema.String,
      }),
    ),
  }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
}).annotate(Tool.Readonly, true);

// The setters are strict, since a misspelled `streamId` would change the whole organization.
export const SetNotificationLevelTool = Tool.make("set_notification_level", {
  description:
    "Choose what the caller is notified of. It limits what is pushed to the caller and counted as unread, never what it can read.",
  parameters: Schema.Struct({
    level: LevelParameterSchema,
    streamId: LevelScopeSchema,
  }),
  success: Schema.Struct({ ok: Schema.Literal(true) }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
})
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Strict, true);

export const SetDefaultNotificationLevelTool = Tool.make("set_default_notification_level", {
  description:
    "Choose what everybody without a setting of their own is notified of. In a channel or thread its creator can, and holders of channel:admin or notification:admin. For the organization it takes notification:admin.",
  parameters: Schema.Struct({
    level: LevelParameterSchema,
    streamId: LevelScopeSchema,
    actorType: Schema.optional(ActorTypeSchema).annotate({
      description: "Only for actors of this type. Defaults to all of them.",
    }),
  }),
  success: Schema.Struct({ ok: Schema.Literal(true) }),
  failure: McpToolError,
  dependencies: [CurrentPrincipal],
})
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Strict, true);

export const MessageLayerMcpToolkit = Toolkit.make(
  WhoAmITool,
  ListChannelsTool,
  CreateChannelTool,
  ListThreadsTool,
  CreateThreadTool,
  ListMessagesTool,
  PostMessageTool,
  EditMessageTool,
  RedactMessageTool,
  UpdateCursorTool,
  GetCursorTool,
  ListMembersTool,
  ListPermissionRequestsTool,
  ResolvePermissionRequestTool,
  GetNotificationSettingsTool,
  SetNotificationLevelTool,
  SetDefaultNotificationLevelTool,
);
