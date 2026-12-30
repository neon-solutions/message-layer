import { Effect } from "effect";
import { ArtifactService } from "./artifacts.js";
import type { RegisterArtifactOptions } from "./artifacts.js";
import { AuditService } from "./audit.js";
import { ChannelService } from "./channels.js";
import { ClientService } from "./clients.js";
import type { RecordMemoryPromotionInput } from "./clients.js";
import { CommandService } from "./commands.js";
import type { GrantLookupInput } from "./grants-ops.js";
import { MessageLayerRuntime } from "./facade-runtime.js";
import { GrantService } from "./grants.js";
import type { MessageVersionsOptions } from "./messages-versions.js";
import type { ReplayNotifiedOptions } from "./messages-read.js";
import type { WriteOptions } from "./messages-write.js";
import { MessageService } from "./messages.js";
import { NotificationService } from "./notifications.js";
import type { SetDefaultNotificationLevelInput, SetNotificationLevelInput } from "./notifications-input.js";
import { OrgService } from "./orgs.js";
import { PermissionRequestService } from "./permission-requests.js";
import { PrivacyService } from "./privacy.js";
import type { ActorType, JsonObject, NotificationLevel, Principal, StreamType, Visibility } from "./schemas.js";
import type {
  AppendMessageInput,
  AppendMessageResult,
  AppendMessageSuccess,
  ApprovalOptions,
  DomainEvent,
  NotifiedActorsOptions,
  PermissionRequestContext,
  QueryMessagesOptions,
  RegisterArtifactInput,
  UnreadSummaryOptions,
} from "./types.js";

type MessageParts = AppendMessageInput["parts"];

export class MessageLayer extends MessageLayerRuntime {
  public async assertOrgActor(principal: Principal): Promise<void> {
    await this.runEffect(Effect.flatMap(PrivacyService, (svc) => svc.assertOrgActor(principal)));
  }

  public async assertCanReadStream(
    principal: Principal,
    streamId: string,
    streamType?: StreamType,
  ) {
    return this.runEffect(
      Effect.flatMap(PrivacyService, (svc) =>
        svc.assertCanReadStream(principal, streamId, streamType),
      ),
    );
  }

  public async describeStream(principal: Principal, streamId: string, streamType?: StreamType) {
    return this.runEffect(
      Effect.flatMap(PrivacyService, (svc) => svc.describeStream(principal, streamId, streamType)),
    );
  }

  public async createOrg(name: string) {
    return this.runEffect(Effect.flatMap(OrgService, (svc) => svc.createOrg(name)));
  }

  public async deleteOrg(principal: Principal, orgId: string) {
    return this.runEffect(Effect.flatMap(OrgService, (svc) => svc.deleteOrg(principal, orgId)));
  }

  public async createActor(orgId: string, actorType: ActorType, displayName: string) {
    return this.runEffect(
      Effect.flatMap(OrgService, (svc) => svc.createActor(orgId, actorType, displayName)),
    );
  }

  public async listMembers(principal: Principal) {
    return this.runEffect(Effect.flatMap(OrgService, (svc) => svc.listMembers(principal)));
  }

  public async listActorSummaries(principal: Principal) {
    return this.runEffect(Effect.flatMap(OrgService, (svc) => svc.listActorSummaries(principal)));
  }

  public async createChannel(
    principal: Principal,
    name: string,
    visibility: Visibility = "private",
    notificationLevel: NotificationLevel | null = null,
  ) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) =>
        svc.createChannel(principal, name, visibility, notificationLevel),
      ),
    );
  }

  public async deleteChannel(principal: Principal, channelId: string) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) => svc.deleteChannel(principal, channelId)),
    );
  }

  public async addChannelMember(
    principal: Principal,
    channelId: string,
    actorId: string,
    role = "member",
  ) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) =>
        svc.addChannelMember(principal, channelId, actorId, role),
      ),
    );
  }

  public async removeChannelMember(principal: Principal, channelId: string, actorId: string) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) =>
        svc.removeChannelMember(principal, channelId, actorId),
      ),
    );
  }

  public async listChannelMembers(principal: Principal, channelId: string) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) => svc.listChannelMembers(principal, channelId)),
    );
  }

  public async createThread(
    principal: Principal,
    channelId: string,
    parentMessageId: string,
    visibility: Visibility = "private",
    notificationLevel: NotificationLevel | null = null,
  ) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) =>
        svc.createThread(principal, channelId, parentMessageId, visibility, notificationLevel),
      ),
    );
  }

  public async listChannels(principal: Principal) {
    return this.runEffect(Effect.flatMap(ChannelService, (svc) => svc.listChannels(principal)));
  }

  public async listThreads(principal: Principal, channelId: string) {
    return this.runEffect(
      Effect.flatMap(ChannelService, (svc) => svc.listThreads(principal, channelId)),
    );
  }

  public async appendMessage(
    principal: Principal,
    input: AppendMessageInput & { readonly autoRequestOnDeny?: false | undefined },
    options?: WriteOptions,
  ): Promise<AppendMessageSuccess>;
  public async appendMessage(principal: Principal, input: AppendMessageInput, options?: WriteOptions): Promise<AppendMessageResult>;
  public async appendMessage(principal: Principal, input: AppendMessageInput, options?: WriteOptions): Promise<AppendMessageResult> {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) => svc.appendMessage(principal, input, options)),
    );
  }

  public async editMessage(principal: Principal, messageId: string, parts: MessageParts, options?: WriteOptions) {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) => svc.editMessage(principal, messageId, parts, options)),
    );
  }

  public async redactMessage(principal: Principal, messageId: string, reason = "") {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) => svc.redactMessage(principal, messageId, reason)),
    );
  }

  public async listMessages(
    principal: Principal,
    streamId: string,
    options?: { readonly streamType?: StreamType; readonly afterSeq?: number; readonly limit?: number },
  ) {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) => svc.listMessages(principal, streamId, options)),
    );
  }

  public async subscribe(
    principal: Principal,
    streamId: string,
    options?: { readonly streamType?: StreamType; readonly fromSeq?: number; readonly limit?: number },
  ) {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) => svc.subscribe(principal, streamId, options)),
    );
  }

  /** The events of a stream that the principal is notified of, and how far the page reached. */
  public async replayNotified(
    principal: Principal,
    streamId: string,
    options?: ReplayNotifiedOptions,
  ) {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) => svc.replayNotified(principal, streamId, options)),
    );
  }

  public async setNotificationLevel(principal: Principal, input: SetNotificationLevelInput) {
    return this.runEffect(
      Effect.flatMap(NotificationService, (svc) => svc.setNotificationLevel(principal, input)),
    );
  }

  public async setDefaultNotificationLevel(
    principal: Principal,
    input: SetDefaultNotificationLevelInput,
  ) {
    return this.runEffect(
      Effect.flatMap(NotificationService, (svc) =>
        svc.setDefaultNotificationLevel(principal, input),
      ),
    );
  }

  public async listNotificationSettings(principal: Principal) {
    return this.runEffect(
      Effect.flatMap(NotificationService, (svc) => svc.listNotificationSettings(principal)),
    );
  }

  public async getNotificationLevel(principal: Principal, streamId: string) {
    return this.runEffect(
      Effect.flatMap(NotificationService, (svc) => svc.getNotificationLevel(principal, streamId)),
    );
  }

  /**
   * The actors to notify of an event: those that can read its stream and whose level lets it
   * through, its author included. None for an event without a stream.
   */
  public async listNotifiedActors(event: DomainEvent, options?: NotifiedActorsOptions) {
    return this.runEffect(
      Effect.flatMap(NotificationService, (svc) => svc.listNotifiedActors(event, options)),
    );
  }

  public async updateCursor(principal: Principal, streamId: string, lastSeenSeq: number, lastAckSeq: number) {
    return this.runEffect(
      Effect.flatMap(MessageService, (svc) =>
        svc.updateCursor(principal, streamId, lastSeenSeq, lastAckSeq),
      ),
    );
  }

  public async getCursor(principal: Principal, streamId: string) {
    return this.runEffect(Effect.flatMap(MessageService, (svc) => svc.getCursor(principal, streamId)));
  }

  public async queryMessages(principal: Principal, options?: QueryMessagesOptions) {
    return this.runEffect(Effect.flatMap(MessageService, (svc) => svc.queryMessages(principal, options)));
  }

  public async getUnreadSummary(principal: Principal, options?: UnreadSummaryOptions) {
    return this.runEffect(Effect.flatMap(MessageService, (svc) => svc.getUnreadSummary(principal, options)));
  }

  public async registerClient(principal: Principal, endpoint: string, metadata?: JsonObject) {
    return this.runEffect(Effect.flatMap(ClientService, (svc) => svc.registerClient(principal, endpoint, metadata)));
  }

  public async createGrant(
    principal: Principal,
    actorId: string,
    resourceType: string,
    resourceId: string | null,
    capability: string,
    expiresAt: string | null = null,
    constraints: JsonObject = {},
    maxUses: number | null = null,
  ) {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) =>
        svc.createGrant({
          principal,
          actorId,
          resourceType,
          resourceId,
          capability,
          expiresAt,
          constraints,
          maxUses,
        }),
      ),
    );
  }

  public async revokeGrant(principal: Principal, grantId: string, reason = "") {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) => svc.revokeGrant(principal, grantId, reason)),
    );
  }

  public async revokeAllGrantsForActor(principal: Principal, actorId: string, reason = "") {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) =>
        svc.revokeAllGrantsForActor(principal, actorId, reason),
      ),
    );
  }

  public async createPermissionRequest(
    principal: Principal,
    action: string,
    resourceType: string,
    resourceId: string | null,
    context: PermissionRequestContext = {},
  ) {
    return this.runEffect(
      Effect.flatMap(PermissionRequestService, (svc) =>
        svc.createPermissionRequest({ principal, action, resourceType, resourceId, context }),
      ),
    );
  }

  public async resolvePermissionRequest(
    principal: Principal,
    requestId: string,
    approve: boolean,
    options: ApprovalOptions = {},
  ) {
    return this.runEffect(
      Effect.flatMap(PermissionRequestService, (svc) =>
        svc.resolvePermissionRequest({ principal, requestId, approve, options }),
      ),
    );
  }

  /** Whether the principal's scopes or a grant for the resource allow the capability. */
  public async hasGrant(input: GrantLookupInput) {
    return this.runEffect(Effect.flatMap(GrantService, (svc) => svc.hasGrant(input)));
  }

  /** Whether the actor has a grant with the capability, for whatever resource. */
  public async checkGrant(orgId: string, actorId: string, capability: string) {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) => svc.checkGrant(orgId, actorId, capability)),
    );
  }

  public async checkGrantForPrincipal(principal: Principal, actorId: string, capability: string) {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) =>
        svc.checkGrantForPrincipal(principal, actorId, capability),
      ),
    );
  }

  public async listActorEffectiveGrants(principal: Principal, actorId: string) {
    return this.runEffect(
      Effect.flatMap(GrantService, (svc) => svc.listActorEffectiveGrants(principal, actorId)),
    );
  }

  public async listOpenPermissionRequests(principal: Principal, actorId?: string) {
    return this.runEffect(
      Effect.flatMap(PermissionRequestService, (svc) =>
        svc.listOpenPermissionRequests(principal, actorId),
      ),
    );
  }

  public async getPermissionRequest(principal: Principal, requestId: string) {
    return this.runEffect(
      Effect.flatMap(PermissionRequestService, (svc) =>
        svc.getPermissionRequest(principal, requestId),
      ),
    );
  }

  public async registerArtifact(principal: Principal, input: RegisterArtifactInput, options?: RegisterArtifactOptions) {
    return this.runEffect(
      Effect.flatMap(ArtifactService, (svc) => svc.registerArtifact(principal, input, options)),
    );
  }

  public async getArtifactMetadata(principal: Principal, artifactId: string) {
    return this.runEffect(
      Effect.flatMap(ArtifactService, (svc) => svc.getArtifactMetadata(principal, artifactId)),
    );
  }

  public async downloadArtifact(principal: Principal, artifactId: string) {
    return this.runEffect(
      Effect.flatMap(ArtifactService, (svc) => svc.downloadArtifact(principal, artifactId)),
    );
  }

  public async listArtifacts(
    principal: Principal,
    streamId: string,
    options?: { readonly streamType?: StreamType; readonly includeDeleted?: boolean },
  ) {
    return this.runEffect(
      Effect.flatMap(ArtifactService, (svc) => svc.listArtifacts(principal, streamId, options)),
    );
  }

  public async deleteArtifact(principal: Principal, artifactId: string, reason = "") {
    return this.runEffect(
      Effect.flatMap(ArtifactService, (svc) => svc.deleteArtifact(principal, artifactId, reason)),
    );
  }

  public async recordMemoryPromotion(
    principal: Principal,
    input: RecordMemoryPromotionInput,
  ) {
    return this.runEffect(
      Effect.flatMap(ClientService, (svc) => svc.recordMemoryPromotion(principal, input)),
    );
  }

  public async registerCommand(
    principal: Principal,
    input: {
      readonly name: string;
      readonly description?: string;
      readonly argsSchema?: JsonObject;
      readonly channelId?: string | null;
    },
  ) {
    return this.runEffect(
      Effect.flatMap(CommandService, (svc) => svc.registerCommand(principal, input)),
    );
  }

  public async listCommands(principal: Principal, channelId?: string | null) {
    return this.runEffect(
      Effect.flatMap(CommandService, (svc) => svc.listCommands(principal, channelId)),
    );
  }

  public async deleteCommand(principal: Principal, commandId: string) {
    return this.runEffect(
      Effect.flatMap(CommandService, (svc) => svc.deleteCommand(principal, commandId)),
    );
  }

  public async messageVersions(principal: Principal, messageId: string, options?: MessageVersionsOptions) {
    return this.runEffect(Effect.flatMap(MessageService, (svc) => svc.messageVersions(principal, messageId, options)));
  }

  public async auditRows(
    orgId: string,
    options?: { readonly actorId?: string; readonly limit?: number },
  ) {
    return this.runEffect(Effect.flatMap(AuditService, (svc) => svc.auditRows(orgId, options)));
  }

  public async verifyAuditChain(orgId: string) {
    return this.runEffect(Effect.flatMap(AuditService, (svc) => svc.verifyAuditChain(orgId)));
  }
}
