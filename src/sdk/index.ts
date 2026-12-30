import { Effect, Redacted, Result } from "effect";
import type { Operations } from "./operations.js";
import { buildPromiseOperations } from "./promise.js";
import type { Rejection } from "./promise.js";
import { buildConnection } from "./transport.js";
import { openSubscription, subscribeAllFrame, subscribeFrame, webSocketUrl } from "./websocket.js";
import type { SubscribeAllOptions, SubscribeOptions } from "./websocket.js";
import type {
  Actor,
  AppendMessageInput,
  AppendMessageResult,
  ArtifactRecord,
  AuditRow,
  Channel,
  ChannelMember,
  CreateGrantInput,
  CreatePermissionRequestInput,
  EffectiveNotificationLevel,
  GrantRecord,
  ListNotifiedEventsOptions,
  MemoryHit,
  MemoryUnit,
  MessageLayerClientOptions,
  MessageRecord,
  MessageVersion,
  NotificationDefaultScope,
  NotificationLevel,
  NotificationScope,
  NotificationSettings,
  NotifiedEvents,
  OrgMember,
  PermissionRequest,
  PermissionRequestRecord,
  QueryMessagesOptions,
  QueryMessagesResult,
  RegisterArtifactInput,
  RegisterCommandInput,
  RegisteredCommand,
  ResolveOptions,
  ResolvePermissionRequestResult,
  SearchEntityType,
  SearchHit,
  SearchSuggestion,
  StreamEvent,
  Thread,
  UnreadSummaryOptions,
  UnreadSummaryResult,
  WaitForPermissionResolutionOptions,
  WebSocketHandle,
  WebhookSubscription,
  WebhookSubscriptionInput,
} from "./types.js";

export type * from "./types.js";

export { MessageLayerHttpError } from "./promise.js";

export { parseWebhookDeliveryEnvelope, verifyWebhookSignature } from "./webhooks.js";

export class MessageLayerClient {
  private readonly operations: Operations<Rejection>;
  private readonly socketUrl: () => string;

  constructor(options: MessageLayerClientOptions) {
    const connection = buildConnection({
      baseUrl: options.baseUrl,
      principal: options.principal,
      apiKeyHeader: options.apiKeyHeader,
      apiKey: options.apiKey === undefined ? undefined : Redacted.make(options.apiKey),
    });

    this.operations = buildPromiseOperations(connection, options.fetch ?? globalThis.fetch);

    const { baseUrl, principal, apiKey, apiKeyHeader } = connection;

    this.socketUrl = () =>
      webSocketUrl(
        baseUrl,
        principal,
        apiKey === undefined ? {} : { [apiKeyHeader]: Redacted.value(apiKey) },
      );
  }

  private async run<A>(
    use: (operations: Operations<Rejection>) => Effect.Effect<A, Rejection>,
    signal?: AbortSignal,
  ): Promise<A> {
    // oxlint-disable-next-line no-restricted-properties -- The methods of this class are the entry points.
    const result = await Effect.runPromise(Effect.result(use(this.operations)), { signal });

    if (Result.isFailure(result)) {
      throw result.failure.value;
    }

    return result.success;
  }

  /** Unauthenticated — no principal required. */
  async createOrg(name: string): Promise<{ orgId: string }> {
    return this.run((sdk) => sdk.createOrg(name));
  }

  /** Requires `org:admin`. */
  async deleteOrg(orgId: string): Promise<void> {
    await this.run((sdk) => sdk.deleteOrg(orgId));
  }

  /** Unauthenticated — no principal required. */
  async createActor(input: {
    readonly orgId: string;
    readonly displayName: string;
    readonly actorType: "human" | "agent" | "app";
  }): Promise<{ actorId: string }> {
    return this.run((sdk) => sdk.createActor(input));
  }

  async listActors(): Promise<Actor[]> {
    return this.run((sdk) => sdk.listActors());
  }

  async revokeAllGrantsForActor(
    actorId: string,
    reason?: string,
  ): Promise<{ revokedGrantIds: string[] }> {
    return this.run((sdk) => sdk.revokeAllGrantsForActor(actorId, reason));
  }

  async listActorGrants(actorId: string): Promise<GrantRecord[]> {
    return this.run((sdk) => sdk.listActorGrants(actorId));
  }

  async listMembers(): Promise<OrgMember[]> {
    return this.run((sdk) => sdk.listMembers());
  }

  async listChannels(): Promise<Channel[]> {
    return this.run((sdk) => sdk.listChannels());
  }

  async createChannel(
    name: string,
    visibility: "public" | "private" = "public",
    notificationLevel?: NotificationLevel,
  ): Promise<{ channelId: string }> {
    return this.run((sdk) => sdk.createChannel(name, visibility, notificationLevel));
  }

  async deleteChannel(channelId: string): Promise<void> {
    await this.run((sdk) => sdk.deleteChannel(channelId));
  }

  async addChannelMember(channelId: string, actorId: string, role = "member"): Promise<void> {
    await this.run((sdk) => sdk.addChannelMember(channelId, actorId, role));
  }

  async removeChannelMember(channelId: string, actorId: string): Promise<void> {
    await this.run((sdk) => sdk.removeChannelMember(channelId, actorId));
  }

  async listChannelMembers(channelId: string): Promise<ChannelMember[]> {
    return this.run((sdk) => sdk.listChannelMembers(channelId));
  }

  async listThreads(channelId: string): Promise<Thread[]> {
    return this.run((sdk) => sdk.listThreads(channelId));
  }

  async createThread(
    channelId: string,
    parentMessageId: string,
    visibility: "public" | "private" = "public",
    notificationLevel?: NotificationLevel,
  ): Promise<{ threadId: string }> {
    return this.run((sdk) =>
      sdk.createThread(channelId, parentMessageId, visibility, notificationLevel),
    );
  }

  async appendMessage(input: AppendMessageInput): Promise<AppendMessageResult> {
    return this.run((sdk) => sdk.appendMessage(input));
  }

  async listMessages(
    streamId: string,
    options?: { readonly afterSeq?: number; readonly limit?: number },
  ): Promise<MessageRecord[]> {
    return this.run((sdk) => sdk.listMessages(streamId, options));
  }

  async queryMessages(options?: QueryMessagesOptions): Promise<QueryMessagesResult> {
    return this.run((sdk) => sdk.queryMessages(options));
  }

  async getUnreadSummary(options?: UnreadSummaryOptions): Promise<UnreadSummaryResult> {
    return this.run((sdk) => sdk.getUnreadSummary(options));
  }

  async listStreamEvents(
    streamId: string,
    options?: { readonly fromSeq?: number },
  ): Promise<StreamEvent[]> {
    return this.run((sdk) => sdk.listStreamEvents(streamId, options));
  }

  /** The events of a stream that you are notified of. */
  async listNotifiedEvents(
    streamId: string,
    options?: ListNotifiedEventsOptions,
  ): Promise<NotifiedEvents> {
    return this.run((sdk) => sdk.listNotifiedEvents(streamId, options));
  }

  /** What you are notified of. `null` removes the setting. */
  async setNotificationLevel(
    level: NotificationLevel | null,
    scope?: NotificationScope,
  ): Promise<void> {
    await this.run((sdk) => sdk.setNotificationLevel(level, scope));
  }

  /**
   * What everybody without a setting of their own is notified of. A channel or thread takes its
   * creator, `channel:admin` or `notification:admin`, the org `notification:admin`.
   */
  async setDefaultNotificationLevel(
    level: NotificationLevel | null,
    scope?: NotificationDefaultScope,
  ): Promise<void> {
    await this.run((sdk) => sdk.setDefaultNotificationLevel(level, scope));
  }

  /** The level that applies to you in a stream, and which setting it comes from. */
  async getNotificationLevel(streamId: string): Promise<EffectiveNotificationLevel> {
    return this.run((sdk) => sdk.getNotificationLevel(streamId));
  }

  /** Your settings, and the defaults of the org and the streams you can read. */
  async listNotificationSettings(): Promise<NotificationSettings> {
    return this.run((sdk) => sdk.listNotificationSettings());
  }

  async editMessage(messageId: string, parts: AppendMessageInput["parts"]): Promise<void> {
    await this.run((sdk) => sdk.editMessage(messageId, parts));
  }

  async redactMessage(messageId: string, reason?: string): Promise<void> {
    await this.run((sdk) => sdk.redactMessage(messageId, reason));
  }

  async updateCursor(
    streamId: string,
    lastSeenSeq: number,
    lastAckSeq = lastSeenSeq,
  ): Promise<void> {
    await this.run((sdk) => sdk.updateCursor(streamId, lastSeenSeq, lastAckSeq));
  }

  async getCursor(
    streamId: string,
  ): Promise<{ lastSeenSeq: number; lastAckSeq: number; updatedAt: string } | null> {
    return this.run((sdk) => sdk.getCursor(streamId));
  }

  async createGrant(input: CreateGrantInput): Promise<{ grantId: string }> {
    return this.run((sdk) => sdk.createGrant(input));
  }

  async revokeGrant(grantId: string): Promise<void> {
    await this.run((sdk) => sdk.revokeGrant(grantId));
  }

  async checkCapability(actorId: string, capability: string): Promise<boolean> {
    return this.run((sdk) => sdk.checkCapability(actorId, capability));
  }

  async createPermissionRequest(
    input: CreatePermissionRequestInput,
  ): Promise<{ requestId: string }> {
    return this.run((sdk) => sdk.createPermissionRequest(input));
  }

  async listPermissionRequests(actorId?: string): Promise<PermissionRequest[]> {
    return this.run((sdk) => sdk.listPermissionRequests(actorId));
  }

  async getPermissionRequest(requestId: string): Promise<PermissionRequestRecord | null> {
    return this.run((sdk) => sdk.getPermissionRequest(requestId));
  }

  async resolvePermissionRequest(
    requestId: string,
    approve: boolean,
    options?: ResolveOptions,
  ): Promise<ResolvePermissionRequestResult> {
    return this.run((sdk) => sdk.resolvePermissionRequest(requestId, approve, options));
  }

  async waitForPermissionResolution(
    requestId: string,
    options?: WaitForPermissionResolutionOptions,
  ): Promise<"open" | "approved" | "denied"> {
    const { signal, timeoutMs, pollIntervalMs } = options ?? {};

    try {
      signal?.throwIfAborted();

      return await this.run(
        (sdk) =>
          sdk.waitForPermissionResolution(requestId, {
            timeout: timeoutMs,
            pollInterval: pollIntervalMs,
          }),
        signal,
      );
    } catch (error) {
      throw signal?.aborted === true
        ? new Error("waitForPermissionResolution aborted", { cause: error })
        : error;
    }
  }

  async registerCommand(
    input: RegisterCommandInput,
  ): Promise<{ commandId: string; requestId: string }> {
    return this.run((sdk) => sdk.registerCommand(input));
  }

  async listCommands(channelId?: string | null): Promise<RegisteredCommand[]> {
    return this.run((sdk) => sdk.listCommands(channelId));
  }

  async deleteCommand(commandId: string): Promise<void> {
    await this.run((sdk) => sdk.deleteCommand(commandId));
  }

  async registerArtifact(input: RegisterArtifactInput): Promise<ArtifactRecord> {
    return this.run((sdk) => sdk.registerArtifact(input));
  }

  async listStreamArtifacts(streamId: string): Promise<ArtifactRecord[]> {
    return this.run((sdk) => sdk.listStreamArtifacts(streamId));
  }

  async fetchAuditRows(options?: {
    readonly actorId?: string;
    readonly limit?: number;
  }): Promise<AuditRow[]> {
    return this.run((sdk) => sdk.fetchAuditRows(options));
  }

  /** What the message said before each edit, oldest first. */
  async fetchMessageVersions(
    messageId: string,
    options?: { readonly afterSeq?: number; readonly limit?: number },
  ): Promise<MessageVersion[]> {
    return this.run((sdk) => sdk.fetchMessageVersions(messageId, options));
  }

  async listMemory(streamId: string): Promise<MemoryUnit[]> {
    return this.run((sdk) => sdk.listMemory(streamId));
  }

  async listPromotedMemory(): Promise<MemoryUnit[]> {
    return this.run((sdk) => sdk.listPromotedMemory());
  }

  async searchMemory(
    query: string,
    options?: { readonly streamId?: string; readonly limit?: number },
  ): Promise<{ query: string; hits: MemoryHit[]; degraded: boolean }> {
    return this.run((sdk) => sdk.searchMemory(query, options));
  }

  async getMemory(memoryId: string): Promise<MemoryUnit> {
    return this.run((sdk) => sdk.getMemory(memoryId));
  }

  async promoteMemory(memoryId: string, summary?: string): Promise<MemoryUnit> {
    return this.run((sdk) => sdk.promoteMemory(memoryId, summary));
  }

  async search(
    query: string,
    options?: {
      readonly entityTypes?: readonly SearchEntityType[];
      readonly streamId?: string;
      readonly actorType?: "human" | "agent" | "app";
      readonly limit?: number;
    },
  ): Promise<{ query: string; hits: SearchHit[]; degraded: boolean }> {
    return this.run((sdk) => sdk.search(query, options));
  }

  async searchSuggest(
    query: string,
    options?: { readonly limit?: number },
  ): Promise<{ query: string; suggestions: SearchSuggestion[] }> {
    return this.run((sdk) => sdk.searchSuggest(query, options));
  }

  async listWebhookSubscriptions(): Promise<WebhookSubscription[]> {
    return this.run((sdk) => sdk.listWebhookSubscriptions());
  }

  async createWebhookSubscription(
    input: WebhookSubscriptionInput,
  ): Promise<{ subscriptionId: string }> {
    const secret = input.secret === undefined ? undefined : Redacted.make(input.secret);

    return this.run((sdk) => sdk.createWebhookSubscription({ ...input, secret }));
  }

  async setWebhookSubscriptionEnabled(subscriptionId: string, enabled: boolean): Promise<void> {
    await this.run((sdk) => sdk.setWebhookSubscriptionEnabled(subscriptionId, enabled));
  }

  /** The events of a stream after `fromSeq` that you are notified of, and then the new ones. */
  subscribe(streamId: string, options: SubscribeOptions): WebSocketHandle {
    return openSubscription(this.socketUrl(), subscribeFrame(streamId, options), options);
  }

  /** The new events you are notified of, from every stream you can read. */
  subscribeAll(options: SubscribeAllOptions): WebSocketHandle {
    return openSubscription(this.socketUrl(), subscribeAllFrame(options), options);
  }
}
