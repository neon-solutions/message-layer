import { Clock, Duration, Effect, Predicate, Schedule, Schema } from "effect";
import { Base64 } from "effect/encoding";
import { pageQuery } from "./client-query.js";
import {
  ArtifactRecordSchema,
  AuditRowSchema,
  MessageVersionSchema,
  PermissionRequestRecordSchema,
  PermissionRequestSchema,
  RegisteredCommandSchema,
  ResolvePermissionRequestResultSchema,
} from "./schemas.js";
import type { SdkTransport } from "./transport.js";
import type {
  ArtifactRecord,
  AuditRow,
  CreateGrantInput,
  CreatePermissionRequestInput,
  MessageVersion,
  PermissionRequest,
  PermissionRequestRecord,
  RegisterArtifactInput,
  RegisterCommandInput,
  RegisteredCommand,
  ResolveOptions,
  ResolvePermissionRequestResult,
} from "./types.js";

export type WaitForPermissionResolutionOptions = {
  /** How long to wait for an answer. Default 5 minutes. */
  readonly timeout?: Duration.Input | undefined;
  /** Default 2 seconds. */
  readonly pollInterval?: Duration.Input | undefined;
};

const GrantIdResponseSchema = Schema.Struct({ grantId: Schema.String });
const HasGrantResponseSchema = Schema.Struct({ hasGrant: Schema.Boolean });
const RequestIdResponseSchema = Schema.Struct({ requestId: Schema.String });
const RequestsResponseSchema = Schema.Struct({ requests: Schema.Array(PermissionRequestSchema) });
const RequestRecordResponseSchema = Schema.Struct({ request: PermissionRequestRecordSchema });

const RegisterCommandResponseSchema = Schema.Struct({
  commandId: Schema.String,
  requestId: Schema.String,
});

const CommandsResponseSchema = Schema.Struct({ commands: Schema.Array(RegisteredCommandSchema) });
const ArtifactResponseSchema = Schema.Struct({ artifact: ArtifactRecordSchema });
const ArtifactsResponseSchema = Schema.Struct({ artifacts: Schema.Array(ArtifactRecordSchema) });
const AuditRowsResponseSchema = Schema.Struct({ rows: Schema.Array(AuditRowSchema) });
const VersionsResponseSchema = Schema.Struct({ versions: Schema.Array(MessageVersionSchema) });

export const buildGrantOperations = <E>(transport: SdkTransport<E>) => ({
  createGrant: (input: CreateGrantInput) =>
    transport
      .requestJson("/v1/grants", GrantIdResponseSchema, { method: "POST", body: input })
      .pipe(
        Effect.withSpan("message_layer.create_grant", {
          attributes: { actorId: input.actorId, capability: input.capability },
        }),
      ),

  revokeGrant: (grantId: string) =>
    transport
      .requestVoid(`/v1/grants/${grantId}/revoke`, { method: "POST" })
      .pipe(Effect.withSpan("message_layer.revoke_grant", { attributes: { grantId } })),

  checkCapability: (actorId: string, capability: string) =>
    transport
      .requestJson(
        `/v1/grants/check?actorId=${encodeURIComponent(actorId)}&capability=${encodeURIComponent(capability)}`,
        HasGrantResponseSchema,
      )
      .pipe(
        Effect.map((result) => result.hasGrant),
        Effect.withSpan("message_layer.check_capability", { attributes: { actorId, capability } }),
      ),
});

export const buildPermissionRequestOperations = <E>(transport: SdkTransport<E>) => {
  const getPermissionRequest = (requestId: string) =>
    transport.findJson(`/v1/permission-requests/${requestId}`, RequestRecordResponseSchema).pipe(
      Effect.map((result): PermissionRequestRecord | null => result?.request ?? null),
      Effect.withSpan("message_layer.get_permission_request", { attributes: { requestId } }),
    );

  return {
    createPermissionRequest: (input: CreatePermissionRequestInput) =>
      transport
        .requestJson("/v1/permission-requests", RequestIdResponseSchema, {
          method: "POST",
          body: {
            action: input.action,
            resourceType: input.resourceType,
            resourceId: input.resourceId,
            context: input.context ?? {},
          },
        })
        .pipe(
          Effect.withSpan("message_layer.create_permission_request", {
            attributes: { action: input.action, resourceType: input.resourceType },
          }),
        ),

    listPermissionRequests: (actorId?: string) => {
      const query =
        actorId !== undefined && actorId.length > 0
          ? `?actorId=${encodeURIComponent(actorId)}`
          : "";

      return transport.requestJson(`/v1/permission-requests${query}`, RequestsResponseSchema).pipe(
        Effect.map((result): PermissionRequest[] => [...result.requests]),
        Effect.withSpan("message_layer.list_permission_requests"),
      );
    },

    /** Null when the request does not exist. */
    getPermissionRequest,

    resolvePermissionRequest: (requestId: string, approve: boolean, options?: ResolveOptions) =>
      transport
        .requestJson(
          `/v1/permission-requests/${requestId}/resolve`,
          ResolvePermissionRequestResultSchema,
          {
            method: "POST",
            body: {
              approve,
              notes: options?.notes ?? (approve ? "approved" : "denied"),
              expiresAt: options?.expiresAt ?? null,
              maxUses: options?.maxUses ?? null,
            },
          },
        )
        .pipe(
          Effect.map((result): ResolvePermissionRequestResult => result),
          Effect.withSpan("message_layer.resolve_permission_request", {
            attributes: { requestId, approve },
          }),
        ),

    /**
     * Asks until somebody answers. It returns `open` when nobody did within `timeout`, and `denied`
     * for a request that does not exist.
     */
    waitForPermissionResolution: Effect.fn("message_layer.wait_for_permission_resolution")(
      function* (requestId: string, options: WaitForPermissionResolutionOptions = {}) {
        const start = yield* Clock.currentTimeMillis;
        const deadline = start + Duration.toMillis(options.timeout ?? "5 minutes");

        return yield* getPermissionRequest(requestId).pipe(
          Effect.map((request) => request?.status ?? "denied"),
          Effect.repeat({
            while: (status) =>
              Effect.map(Clock.currentTimeMillis, (now) => status === "open" && now < deadline),
            schedule: Schedule.spaced(options.pollInterval ?? "2 seconds"),
          }),
        );
      },
    ),
  };
};

export const buildCommandOperations = <E>(transport: SdkTransport<E>) => ({
  registerCommand: (input: RegisterCommandInput) =>
    transport
      .requestJson("/v1/commands", RegisterCommandResponseSchema, {
        method: "POST",
        body: {
          name: input.name,
          description: input.description,
          argsSchema: input.argsSchema ?? {},
          channelId: input.channelId ?? null,
        },
      })
      .pipe(
        Effect.withSpan("message_layer.register_command", { attributes: { name: input.name } }),
      ),

  listCommands: (channelId?: string | null) => {
    const query =
      channelId !== undefined && channelId !== null && channelId.length > 0
        ? `?channelId=${encodeURIComponent(channelId)}`
        : "";

    return transport.requestJson(`/v1/commands${query}`, CommandsResponseSchema).pipe(
      Effect.map((result): RegisteredCommand[] => [...result.commands]),
      Effect.withSpan("message_layer.list_commands"),
    );
  },

  deleteCommand: (commandId: string) =>
    transport
      .requestVoid(`/v1/commands/${commandId}`, { method: "DELETE" })
      .pipe(Effect.withSpan("message_layer.delete_command", { attributes: { commandId } })),
});

export const buildRecordOperations = <E>(transport: SdkTransport<E>) => ({
  registerArtifact: (input: RegisterArtifactInput) =>
    transport
      .requestJson("/v1/artifacts", ArtifactResponseSchema, {
        method: "POST",
        body: {
          streamId: input.streamId,
          streamType: input.streamType,
          filename: input.filename,
          contentType: input.contentType,
          contentBase64: Predicate.isString(input.content)
            ? input.content
            : Base64.encode(input.content),
          sha256: input.sha256,
        },
      })
      .pipe(
        Effect.map((result): ArtifactRecord => result.artifact),
        Effect.withSpan("message_layer.register_artifact", {
          attributes: { streamId: input.streamId, contentType: input.contentType },
        }),
      ),

  listStreamArtifacts: (streamId: string) =>
    transport.requestJson(`/v1/streams/${streamId}/artifacts`, ArtifactsResponseSchema).pipe(
      Effect.map((result): ArtifactRecord[] => [...result.artifacts]),
      Effect.withSpan("message_layer.list_stream_artifacts", { attributes: { streamId } }),
    ),

  fetchAuditRows: (options?: { readonly actorId?: string; readonly limit?: number }) => {
    const params = new URLSearchParams();

    if (options?.actorId !== undefined && options.actorId.length > 0) {
      params.set("actorId", options.actorId);
    }

    if (options?.limit !== undefined && options.limit > 0) {
      params.set("limit", String(options.limit));
    }

    const qs = params.toString();

    return transport
      .requestJson(`/v1/audit/rows${qs.length > 0 ? `?${qs}` : ""}`, AuditRowsResponseSchema)
      .pipe(
        Effect.map((result): AuditRow[] => [...result.rows]),
        Effect.withSpan("message_layer.fetch_audit_rows"),
      );
  },

  /** What the message said before each edit, oldest first. */
  fetchMessageVersions: (
    messageId: string,
    options: { readonly afterSeq?: number; readonly limit?: number } = {},
  ) =>
    transport
      .requestJson(
        `/v1/audit/messages/${messageId}/versions${pageQuery(options)}`,
        VersionsResponseSchema,
      )
      .pipe(
        Effect.map((result): MessageVersion[] => [...result.versions]),
        Effect.withSpan("message_layer.fetch_message_versions", { attributes: { messageId } }),
      ),
});
