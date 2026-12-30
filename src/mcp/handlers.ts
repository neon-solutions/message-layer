import { Effect } from "effect";
import type { Tool } from "effect/ai";
import { ChannelService } from "../core/channels.js";
import type { MessageLayerDomainError } from "../core/errors.js";
import { MessageService } from "../core/messages.js";
import { NotificationService } from "../core/notifications.js";
import { OrgService } from "../core/orgs.js";
import { PermissionRequestService } from "../core/permission-requests.js";
import type { JsonObject } from "../core/schemas.js";
import { CurrentPrincipal, logInternalError, mapDomainErrorToMcpToolError } from "./principal.js";
import type { McpToolError } from "./principal.js";
import { MessageLayerMcpToolkit } from "./tools.js";

type Tools = typeof MessageLayerMcpToolkit.tools;

type ToolInput<Name extends keyof Tools> = Tool.Parameters<Tools[Name]>;

// Match the HTTP transport's uninterruptible boundary so a client cancellation mid-commit
// cannot commit a row to Postgres while dropping its post-commit EventBus publish.
const mapToolFailure = <A, R>(
  effect: Effect.Effect<A, MessageLayerDomainError, R>,
): Effect.Effect<A, McpToolError, R> =>
  effect.pipe(
    Effect.tapError(logInternalError("MCP tool failed")),
    Effect.mapError(mapDomainErrorToMcpToolError),
    Effect.uninterruptible,
  );

const buildTextPartPayload = (text: string, metadata: JsonObject | undefined): JsonObject =>
  metadata === undefined ? { text } : { text, metadata };

const channelHandlers = Effect.gen(function* () {
  const channelService = yield* ChannelService;

  return {
    list_channels: Effect.fn("mcp.list_channels")(
      function* () {
        const principal = yield* CurrentPrincipal;
        const channels = yield* channelService.listChannels(principal);

        return { channels };
      },
      mapToolFailure,
    ),

    create_channel: Effect.fn("mcp.create_channel")(
      function* (params: ToolInput<"create_channel">) {
        const principal = yield* CurrentPrincipal;

        const channelId = yield* channelService.createChannel(
          principal,
          params.name,
          params.visibility ?? "private",
          params.notificationLevel,
        );

        return { channelId };
      },
      mapToolFailure,
    ),

    list_threads: Effect.fn("mcp.list_threads")(
      function* (params: ToolInput<"list_threads">) {
        const principal = yield* CurrentPrincipal;
        const threads = yield* channelService.listThreads(principal, params.channelId);

        return { threads };
      },
      mapToolFailure,
    ),

    create_thread: Effect.fn("mcp.create_thread")(
      function* (params: ToolInput<"create_thread">) {
        const principal = yield* CurrentPrincipal;

        const threadId = yield* channelService.createThread(
          principal,
          params.channelId,
          params.parentMessageId,
          params.visibility ?? "private",
          params.notificationLevel,
        );

        return { threadId };
      },
      mapToolFailure,
    ),
  };
});

const messageHandlers = Effect.gen(function* () {
  const messageService = yield* MessageService;

  return {
    list_messages: Effect.fn("mcp.list_messages")(
      function* (params: ToolInput<"list_messages">) {
        const principal = yield* CurrentPrincipal;

        const messages = yield* messageService.listMessages(principal, params.streamId, {
          streamType: params.streamType,
          afterSeq: params.afterSeq,
          limit: params.limit,
        });

        return { messages };
      },
      mapToolFailure,
    ),

    post_message: Effect.fn("mcp.post_message")(
      function* (params: ToolInput<"post_message">) {
        const principal = yield* CurrentPrincipal;

        const result = yield* messageService.appendMessage(principal, {
          streamId: params.streamId,
          streamType: params.streamType ?? "channel",
          parts: [{ type: "text", payload: buildTextPartPayload(params.text, params.metadata) }],
          idempotencyKey: params.idempotencyKey,
          autoRequestOnDeny: params.autoRequestOnDeny,
        });

        if (result.denied === true) {
          return {
            status: "pending_approval" as const,
            requestId: result.requestId,
            capability: result.capability,
            resourceType: result.resourceType,
            resourceId: result.resourceId,
          };
        }

        return {
          status: "appended" as const,
          messageId: result.messageId,
          streamSeq: result.streamSeq,
          idempotent: result.idempotent,
        };
      },
      mapToolFailure,
    ),

    update_cursor: Effect.fn("mcp.update_cursor")(
      function* (params: ToolInput<"update_cursor">) {
        const principal = yield* CurrentPrincipal;

        yield* messageService.updateCursor(
          principal,
          params.streamId,
          params.lastSeenSeq,
          params.lastAckSeq,
        );

        return { ok: true as const };
      },
      mapToolFailure,
    ),

    get_cursor: Effect.fn("mcp.get_cursor")(
      function* (params: ToolInput<"get_cursor">) {
        const principal = yield* CurrentPrincipal;
        const cursor = yield* messageService.getCursor(principal, params.streamId);

        return { cursor };
      },
      mapToolFailure,
    ),
  };
});

const messageChangeHandlers = Effect.gen(function* () {
  const messageService = yield* MessageService;

  return {
    edit_message: Effect.fn("mcp.edit_message")(
      function* (params: ToolInput<"edit_message">) {
        const principal = yield* CurrentPrincipal;

        yield* messageService.editMessage(principal, params.messageId, [
          { type: "text", payload: buildTextPartPayload(params.text, params.metadata) },
        ]);

        return { ok: true as const };
      },
      mapToolFailure,
    ),

    redact_message: Effect.fn("mcp.redact_message")(
      function* (params: ToolInput<"redact_message">) {
        const principal = yield* CurrentPrincipal;

        yield* messageService.redactMessage(principal, params.messageId, params.reason);

        return { ok: true as const };
      },
      mapToolFailure,
    ),
  };
});

const orgAndPermissionHandlers = Effect.gen(function* () {
  const orgService = yield* OrgService;
  const permissionService = yield* PermissionRequestService;

  return {
    whoami: Effect.fn("mcp.whoami")(function* () {
      const principal = yield* CurrentPrincipal;

      return {
        actorId: principal.actorId,
        orgId: principal.orgId,
        scopes: [...principal.scopes],
        provider: principal.provider,
      };
    }),

    list_members: Effect.fn("mcp.list_members")(
      function* () {
        const principal = yield* CurrentPrincipal;
        const members = yield* orgService.listActorSummaries(principal);

        return { members };
      },
      mapToolFailure,
    ),

    list_permission_requests: Effect.fn("mcp.list_permission_requests")(
      function* (params: ToolInput<"list_permission_requests">) {
        const principal = yield* CurrentPrincipal;

        const requests = yield* permissionService.listOpenPermissionRequests(
          principal,
          params.actorId,
        );

        return { requests };
      },
      mapToolFailure,
    ),

    resolve_permission_request: Effect.fn("mcp.resolve_permission_request")(
      function* (params: ToolInput<"resolve_permission_request">) {
        const principal = yield* CurrentPrincipal;

        const result = yield* permissionService.resolvePermissionRequest({
          principal,
          requestId: params.requestId,
          approve: params.approve,
          options: {
            expiresAt: params.expiresAt,
            maxUses: params.maxUses,
            notes: params.notes,
          },
        });

        return { result };
      },
      mapToolFailure,
    ),
  };
});

const notificationHandlers = Effect.gen(function* () {
  const notificationService = yield* NotificationService;

  return {
    get_notification_settings: Effect.fn("mcp.get_notification_settings")(
      function* () {
        const principal = yield* CurrentPrincipal;

        return yield* notificationService.listNotificationSettings(principal);
      },
      mapToolFailure,
    ),

    set_notification_level: Effect.fn("mcp.set_notification_level")(
      function* (params: ToolInput<"set_notification_level">) {
        const principal = yield* CurrentPrincipal;

        yield* notificationService.setNotificationLevel(principal, params);

        return { ok: true } as const;
      },
      mapToolFailure,
    ),

    set_default_notification_level: Effect.fn("mcp.set_default_notification_level")(
      function* (params: ToolInput<"set_default_notification_level">) {
        const principal = yield* CurrentPrincipal;

        yield* notificationService.setDefaultNotificationLevel(principal, params);

        return { ok: true } as const;
      },
      mapToolFailure,
    ),
  };
});

export const MessageLayerMcpHandlersLayer = MessageLayerMcpToolkit.toLayer(
  Effect.gen(function* () {
    return {
      ...(yield* orgAndPermissionHandlers),
      ...(yield* channelHandlers),
      ...(yield* messageHandlers),
      ...(yield* messageChangeHandlers),
      ...(yield* notificationHandlers),
    };
  }),
);
