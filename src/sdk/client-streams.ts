import { Effect, Schema } from "effect";
import { pageQuery } from "./client-query.js";
import {
  ActorSchema,
  AppendMessageWireResponseSchema,
  ChannelMemberSchema,
  ChannelSchema,
  CursorSchema,
  GrantRecordSchema,
  MessageRecordSchema,
  NotifiedEventsSchema,
  OrgMemberSchema,
  StreamEventSchema,
  ThreadSchema,
} from "./schemas.js";
import type { SdkTransport } from "./transport.js";
import type {
  Actor,
  AppendMessageInput,
  AppendMessageResult,
  Channel,
  ChannelMember,
  GrantRecord,
  ListNotifiedEventsOptions,
  MessageRecord,
  NotificationLevel,
  NotifiedEvents,
  OrgMember,
  StreamEvent,
  Thread,
} from "./types.js";

const OrgIdResponseSchema = Schema.Struct({ orgId: Schema.String });
const ActorIdResponseSchema = Schema.Struct({ actorId: Schema.String });
const ActorsResponseSchema = Schema.Struct({ actors: Schema.Array(ActorSchema) });
const RevokeAllResponseSchema = Schema.Struct({ revokedGrantIds: Schema.Array(Schema.String) });
const GrantsResponseSchema = Schema.Struct({ grants: Schema.Array(GrantRecordSchema) });
const MembersResponseSchema = Schema.Struct({ members: Schema.Array(OrgMemberSchema) });
const ChannelsResponseSchema = Schema.Struct({ channels: Schema.Array(ChannelSchema) });
const ChannelIdResponseSchema = Schema.Struct({ channelId: Schema.String });
const ChannelMembersResponseSchema = Schema.Struct({ members: Schema.Array(ChannelMemberSchema) });
const ThreadsResponseSchema = Schema.Struct({ threads: Schema.Array(ThreadSchema) });
const ThreadIdResponseSchema = Schema.Struct({ threadId: Schema.String });
const MessagesResponseSchema = Schema.Struct({ messages: Schema.Array(MessageRecordSchema) });
const StreamEventsResponseSchema = Schema.Struct({ events: Schema.Array(StreamEventSchema) });
const CursorResponseSchema = Schema.Struct({ cursor: Schema.NullOr(CursorSchema) });

type Cursor = {
  readonly lastSeenSeq: number;
  readonly lastAckSeq: number;
  readonly updatedAt: string;
};

export const buildOrgOperations = <E>(transport: SdkTransport<E>) => ({
  /** Needs no principal. */
  createOrg: (name: string) =>
    transport
      .requestJson("/v1/orgs", OrgIdResponseSchema, {
        method: "POST",
        body: { name },
        noAuth: true,
      })
      .pipe(Effect.withSpan("message_layer.create_org")),

  /** Requires `org:admin`. */
  deleteOrg: (orgId: string) =>
    transport
      .requestVoid(`/v1/orgs/${orgId}`, { method: "DELETE" })
      .pipe(Effect.withSpan("message_layer.delete_org", { attributes: { orgId } })),

  /** Needs no principal. */
  createActor: (input: {
    readonly orgId: string;
    readonly displayName: string;
    readonly actorType: "human" | "agent" | "app";
  }) =>
    transport
      .requestJson("/v1/actors", ActorIdResponseSchema, {
        method: "POST",
        body: input,
        noAuth: true,
      })
      .pipe(
        Effect.withSpan("message_layer.create_actor", { attributes: { orgId: input.orgId } }),
      ),

  listActors: () =>
    transport.requestJson("/v1/actors", ActorsResponseSchema).pipe(
      Effect.map((result): Actor[] => [...result.actors]),
      Effect.withSpan("message_layer.list_actors"),
    ),

  revokeAllGrantsForActor: (actorId: string, reason?: string) =>
    transport
      .requestJson(`/v1/actors/${actorId}/revoke-grants`, RevokeAllResponseSchema, {
        method: "POST",
        body: { reason: reason ?? "" },
      })
      .pipe(
        Effect.map((result) => ({ revokedGrantIds: [...result.revokedGrantIds] })),
        Effect.withSpan("message_layer.revoke_all_grants_for_actor", { attributes: { actorId } }),
      ),

  listActorGrants: (actorId: string) =>
    transport.requestJson(`/v1/actors/${actorId}/grants`, GrantsResponseSchema).pipe(
      Effect.map((result): GrantRecord[] => [...result.grants]),
      Effect.withSpan("message_layer.list_actor_grants", { attributes: { actorId } }),
    ),

  listMembers: () =>
    transport.requestJson("/v1/members", MembersResponseSchema).pipe(
      Effect.map((result): OrgMember[] => [...result.members]),
      Effect.withSpan("message_layer.list_members"),
    ),
});

export const buildChannelOperations = <E>(transport: SdkTransport<E>) => ({
  listChannels: () =>
    transport.requestJson("/v1/channels", ChannelsResponseSchema).pipe(
      Effect.map((result): Channel[] => [...result.channels]),
      Effect.withSpan("message_layer.list_channels"),
    ),

  createChannel: (
    name: string,
    visibility: "public" | "private" = "public",
    notificationLevel?: NotificationLevel,
  ) =>
    transport
      .requestJson("/v1/channels", ChannelIdResponseSchema, {
        method: "POST",
        body: { name, visibility, notificationLevel },
      })
      .pipe(Effect.withSpan("message_layer.create_channel", { attributes: { visibility } })),

  deleteChannel: (channelId: string) =>
    transport
      .requestVoid(`/v1/channels/${channelId}`, { method: "DELETE" })
      .pipe(Effect.withSpan("message_layer.delete_channel", { attributes: { channelId } })),

  addChannelMember: (channelId: string, actorId: string, role = "member") =>
    transport
      .requestVoid(`/v1/channels/${channelId}/members`, {
        method: "POST",
        body: { actorId, role },
      })
      .pipe(
        Effect.withSpan("message_layer.add_channel_member", { attributes: { channelId, actorId } }),
      ),

  removeChannelMember: (channelId: string, actorId: string) =>
    transport
      .requestVoid(`/v1/channels/${channelId}/members/${actorId}`, { method: "DELETE" })
      .pipe(
        Effect.withSpan("message_layer.remove_channel_member", {
          attributes: { channelId, actorId },
        }),
      ),

  listChannelMembers: (channelId: string) =>
    transport.requestJson(`/v1/channels/${channelId}/members`, ChannelMembersResponseSchema).pipe(
      Effect.map((result): ChannelMember[] => [...result.members]),
      Effect.withSpan("message_layer.list_channel_members", { attributes: { channelId } }),
    ),

  listThreads: (channelId: string) =>
    transport.requestJson(`/v1/channels/${channelId}/threads`, ThreadsResponseSchema).pipe(
      Effect.map((result): Thread[] => [...result.threads]),
      Effect.withSpan("message_layer.list_threads", { attributes: { channelId } }),
    ),

  createThread: (
    channelId: string,
    parentMessageId: string,
    visibility: "public" | "private" = "public",
    notificationLevel?: NotificationLevel,
  ) =>
    transport
      .requestJson("/v1/threads", ThreadIdResponseSchema, {
        method: "POST",
        body: { channelId, parentMessageId, visibility, notificationLevel },
      })
      .pipe(
        Effect.withSpan("message_layer.create_thread", {
          attributes: { channelId, parentMessageId },
        }),
      ),
});

const toAppendResult = (
  result: typeof AppendMessageWireResponseSchema.Type,
): AppendMessageResult =>
  result.denied === true
    ? {
        ok: false,
        denied: true,
        permissionRequestId: result.requestId ?? result.permissionRequestId ?? "",
        capability: result.capability ?? "message:append",
      }
    : { ok: true, messageId: result.messageId ?? "", denied: false };

export const buildMessageOperations = <E>(transport: SdkTransport<E>) => ({
  appendMessage: (input: AppendMessageInput) =>
    transport
      .requestJson("/v1/messages", AppendMessageWireResponseSchema, {
        method: "POST",
        body: {
          streamId: input.streamId,
          streamType: input.streamType,
          parts: input.parts,
          idempotencyKey: input.idempotencyKey,
          autoRequestOnDeny: input.autoRequestOnDeny,
        },
      })
      .pipe(
        Effect.map(toAppendResult),
        Effect.withSpan("message_layer.append_message", {
          attributes: { streamId: input.streamId, streamType: input.streamType },
        }),
      ),

  listMessages: (
    streamId: string,
    options: { readonly afterSeq?: number; readonly limit?: number } = {},
  ) =>
    transport
      .requestJson(`/v1/streams/${streamId}/messages${pageQuery(options)}`, MessagesResponseSchema)
      .pipe(
        Effect.map((result): MessageRecord[] => [...result.messages]),
        Effect.withSpan("message_layer.list_messages", { attributes: { streamId } }),
      ),

  listStreamEvents: (streamId: string, options: { readonly fromSeq?: number } = {}) =>
    transport
      .requestJson(
        `/v1/streams/${streamId}/subscribe?fromSeq=${options.fromSeq ?? 0}`,
        StreamEventsResponseSchema,
      )
      .pipe(
        Effect.map((result): StreamEvent[] => [...result.events]),
        Effect.withSpan("message_layer.list_stream_events", { attributes: { streamId } }),
      ),

  listNotifiedEvents: (
    streamId: string,
    { fromSeq = 0, notificationLevel }: ListNotifiedEventsOptions = {},
  ) =>
    transport
      .requestJson(
        `/v1/streams/${streamId}/subscribe?fromSeq=${fromSeq}&notified=true${
          notificationLevel === undefined ? "" : `&notificationLevel=${notificationLevel}`
        }`,
        NotifiedEventsSchema,
      )
      .pipe(
        Effect.map((result): NotifiedEvents => ({ ...result, events: [...result.events] })),
        Effect.withSpan("message_layer.list_notified_events", { attributes: { streamId } }),
      ),

  editMessage: (messageId: string, parts: AppendMessageInput["parts"]) =>
    transport
      .requestVoid(`/v1/messages/${messageId}/edit`, { method: "POST", body: { parts } })
      .pipe(Effect.withSpan("message_layer.edit_message", { attributes: { messageId } })),

  redactMessage: (messageId: string, reason?: string) =>
    transport
      .requestVoid(`/v1/messages/${messageId}/redact`, {
        method: "POST",
        body: { reason: reason ?? "" },
      })
      .pipe(Effect.withSpan("message_layer.redact_message", { attributes: { messageId } })),

  updateCursor: (streamId: string, lastSeenSeq: number, lastAckSeq = lastSeenSeq) =>
    transport
      .requestVoid("/v1/cursors", {
        method: "POST",
        body: { streamId, lastSeenSeq, lastAckSeq },
      })
      .pipe(Effect.withSpan("message_layer.update_cursor", { attributes: { streamId } })),

  getCursor: (streamId: string) =>
    transport.requestJson(`/v1/streams/${streamId}/cursor`, CursorResponseSchema).pipe(
      Effect.map((result): Cursor | null => result.cursor),
      Effect.withSpan("message_layer.get_cursor", { attributes: { streamId } }),
    ),
});
