import { Context, Effect, Layer } from "effect";
import { DatabaseService } from "./db.js";
import type {
  DatabaseError,
  PermissionDeniedError,
  ResourceNotFoundError,
  ValidationFailedError,
} from "./errors.js";
import { readMessageEventsOp } from "./event-feed-messages.js";
import type { MessageFeedData, MessageFeedInput } from "./event-feed-messages.js";
import type { FeedPage, FeedPosition } from "./event-feed-page.js";
import { readCreatedRequestsOp, readResolvedRequestsOp } from "./event-feed-permission-requests.js";
import type {
  PermissionRequestFeedData,
  PermissionResolutionFeedData,
} from "./event-feed-permission-requests.js";
import { GrantService } from "./grants.js";
import { PrivacyService } from "./privacy.js";

type FeedError = PermissionDeniedError | ValidationFailedError | DatabaseError;

/**
 * What happened in an org since a cursor, as one actor may see it now. Access is checked on every
 * read, so an actor that lost access to a stream gets none of its events, earlier ones included.
 */
export type EventFeedApi = {
  readonly readMessages: (
    input: MessageFeedInput,
  ) => Effect.Effect<FeedPage<MessageFeedData>, FeedError | ResourceNotFoundError>;
  readonly readCreatedRequests: (
    position: FeedPosition,
  ) => Effect.Effect<FeedPage<PermissionRequestFeedData>, FeedError>;
  readonly readResolvedRequests: (
    position: FeedPosition,
  ) => Effect.Effect<FeedPage<PermissionResolutionFeedData>, FeedError>;
};

export class EventFeedService extends Context.Service<EventFeedService, EventFeedApi>()(
  "message-layer/core/event-feed/EventFeedService",
) {
  static readonly make = Effect.gen(function* () {
    const db = yield* DatabaseService;
    const privacy = yield* PrivacyService;
    const grants = yield* GrantService;
    const deps = { db, privacy, grants };

    return {
      readMessages: readMessageEventsOp(deps),
      readCreatedRequests: readCreatedRequestsOp(deps),
      readResolvedRequests: readResolvedRequestsOp(deps),
    };
  });

  static readonly layer: Layer.Layer<
    EventFeedService,
    never,
    DatabaseService | PrivacyService | GrantService
  > = Layer.effect(this, this.make);
}
