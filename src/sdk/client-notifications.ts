import { Effect } from "effect";
import { EffectiveNotificationLevelSchema, NotificationSettingsSchema } from "./schemas.js";
import type { SdkTransport } from "./transport.js";
import type {
  EffectiveNotificationLevel,
  NotificationDefaultScope,
  NotificationLevel,
  NotificationScope,
  NotificationSettings,
} from "./types.js";

export const buildNotificationOperations = <E>(transport: SdkTransport<E>) => ({
  /** What you are notified of. `null` removes the setting. */
  setNotificationLevel: (level: NotificationLevel | null, scope: NotificationScope = {}) =>
    transport
      .requestVoid("/v1/notifications/settings", {
        method: "PUT",
        body: { level, streamId: scope.streamId },
      })
      .pipe(Effect.withSpan("message_layer.set_notification_level")),

  /**
   * What everybody without a setting of their own is notified of. A channel or thread takes its
   * creator, `channel:admin` or `notification:admin`, the org `notification:admin`.
   */
  setDefaultNotificationLevel: (
    level: NotificationLevel | null,
    scope: NotificationDefaultScope = {},
  ) =>
    transport
      .requestVoid("/v1/notifications/defaults", {
        method: "PUT",
        body: { level, streamId: scope.streamId, actorType: scope.actorType },
      })
      .pipe(Effect.withSpan("message_layer.set_default_notification_level")),

  /** The level that applies to you in a stream, and which setting it comes from. */
  getNotificationLevel: (streamId: string) =>
    transport
      .requestJson(`/v1/streams/${streamId}/notifications`, EffectiveNotificationLevelSchema)
      .pipe(
        Effect.map((result): EffectiveNotificationLevel => result),
        Effect.withSpan("message_layer.get_notification_level", { attributes: { streamId } }),
      ),

  /** Your settings, and the defaults of the org and the streams you can read. */
  listNotificationSettings: () =>
    transport.requestJson("/v1/notifications", NotificationSettingsSchema).pipe(
      Effect.map((result): NotificationSettings => result),
      Effect.withSpan("message_layer.list_notification_settings"),
    ),
});
