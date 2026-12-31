import { Effect } from "effect";
import {
  SetDefaultNotificationLevelInputSchema,
  SetNotificationLevelInputSchema,
} from "../core/notifications-input.js";
import { NotificationService } from "../core/notifications.js";
import type { MessageLayerHttpApp } from "./app.js";
import {
  decodeStrictJsonBody,
  jsonResponse,
  readPathParam,
  requirePrincipalEffect,
} from "./helpers.js";

export const registerNotificationRoutes = (app: MessageLayerHttpApp): void => {
  app.addEffectRoute(
    "GET",
    "/v1/notifications",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const notifications = yield* NotificationService;
      const { settings, defaults } = yield* notifications.listNotificationSettings(principal);

      return jsonResponse({ settings, defaults });
    }),
  );

  app.addEffectRoute(
    "PUT",
    "/v1/notifications/settings",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeStrictJsonBody(SetNotificationLevelInputSchema);
      const notifications = yield* NotificationService;

      yield* notifications.setNotificationLevel(principal, body);

      return jsonResponse({ ok: true });
    }),
  );

  app.addEffectRoute(
    "PUT",
    "/v1/notifications/defaults",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const body = yield* decodeStrictJsonBody(SetDefaultNotificationLevelInputSchema);
      const notifications = yield* NotificationService;

      yield* notifications.setDefaultNotificationLevel(principal, body);

      return jsonResponse({ ok: true });
    }),
  );

  app.addEffectRoute(
    "GET",
    "/v1/streams/:streamId/notifications",
    Effect.gen(function* () {
      const principal = yield* requirePrincipalEffect;
      const streamId = yield* readPathParam("streamId");
      const notifications = yield* NotificationService;
      const { level, source } = yield* notifications.getNotificationLevel(principal, streamId);

      return jsonResponse({ level, source });
    }),
  );
};
