import { createMcpHandler, McpServer } from "@modelcontextprotocol/server";
import type { ServerContext } from "@modelcontextprotocol/server";
import { EventsError, EventsExtension } from "@modelcontextprotocol/server/ext/events";
import type { CheckContext, EventResult } from "@modelcontextprotocol/server/ext/events";
import { Cause, Effect, Exit, Latch, Match, Option, Schema, Semaphore } from "effect";
import type { MessageLayerDomainError } from "../core/errors.js";
import { FEED_PREVIEW_LENGTH } from "../core/event-feed-messages.js";
import type { MessageFeedType } from "../core/event-feed-messages.js";
import type { FeedPage, FeedPosition } from "../core/event-feed-page.js";
import { EventFeedService } from "../core/event-feed.js";
import type { EventFeedApi } from "../core/event-feed.js";
import { EventBusService } from "../core/events.js";
import type { EventBusApi } from "../core/events.js";
import type { MessageLayer } from "../core/facade.js";
import {
  NotificationLevelSchema,
  PositiveIntSchema,
  PrincipalSchema,
  StreamTypeSchema,
} from "../core/schemas.js";
import type { EventType, Principal } from "../core/schemas.js";
import { logDefects, logInternalError } from "./principal.js";

/** How soon a stream sees an event that another process wrote, which this one's bus doesn't carry. */
const OTHER_PROCESS_INTERVAL = "5 seconds";

/** The pause between two reads of a stream, so a busy org costs each at most one read a second. */
const READ_INTERVAL_MS = 1000;

/**
 * How many reads run at once. One write wakes every stream of an org, and their reads would
 * otherwise take all connections of the pool, ten by default, from other requests.
 */
const CONCURRENT_READS = 4;

const CheckContextSchema = Schema.Struct({
  principal: Schema.fromJsonString(PrincipalSchema),
  maxEvents: PositiveIntSchema,
});

const includeOwn = Schema.Boolean.annotate({
  description: "Also send events the subscriber caused. Defaults to false.",
}).pipe(Schema.optionalKey);

const MessageArgumentsSchema = Schema.Struct({
  streamId: Schema.NonEmptyString.annotate({
    description:
      "A channel, with all of its threads, or one thread. Defaults to every stream the subscriber can read.",
  }).pipe(Schema.optionalKey),
  notificationLevel: NotificationLevelSchema.annotate({
    description:
      "Replaces the subscriber's notification settings: all messages, only those that mention it or call its commands, or none.",
  }).pipe(Schema.optionalKey),
  includeOwn,
});

const PermissionArgumentsSchema = Schema.Struct({ includeOwn });

const MessagePayloadSchema = Schema.Struct({
  messageId: Schema.String,
  streamId: Schema.String.annotate({
    description: "Reply with post_message, passing this streamId and the streamType.",
  }),
  streamType: StreamTypeSchema,
  streamSeq: Schema.Finite.annotate({
    description: "Read the whole message with list_messages, afterSeq: streamSeq - 1 and limit: 1.",
  }),
  channelId: Schema.String,
  parentMessageId: Schema.NullOr(Schema.String).annotate({
    description: "The message a thread replies to. Null in a channel.",
  }),
  actorId: Schema.String.annotate({ description: "Who caused the event." }),
  preview: Schema.NullOr(Schema.String).annotate({
    description: `The first ${FEED_PREVIEW_LENGTH} characters of the message's current text. Null without text or once redacted.`,
  }),
});

const permissionRequestFields = {
  requesterActorId: Schema.String,
  action: Schema.String,
  resourceType: Schema.String,
  resourceId: Schema.NullOr(Schema.String),
};

const PermissionRequestPayloadSchema = Schema.Struct({
  requestId: Schema.String.annotate({
    description:
      "Read the request's context with list_permission_requests, actorId: requesterActorId. Decide with resolve_permission_request.",
  }),
  ...permissionRequestFields,
});

const PermissionResolutionPayloadSchema = Schema.Struct({
  requestId: Schema.String,
  ...permissionRequestFields,
  status: Schema.Literals(["approved", "denied"]),
  resolverActorId: Schema.String,
  grantId: Schema.NullOr(Schema.String),
});

const messageEvents: readonly { readonly name: MessageFeedType; readonly description: string }[] = [
  { name: "message.appended", description: "A message was posted in a channel or a thread." },
  { name: "message.edited", description: "A message's content was replaced." },
  { name: "message.redacted", description: "A message's content was deleted." },
  { name: "mention.recorded", description: "A message mentions the subscriber." },
];

const toStandard = <S extends Schema.ConstraintDecoder<unknown>>(schema: S) =>
  Schema.toStandardJSONSchemaV1(Schema.toStandardSchemaV1(schema));

/** Refuses unknown arguments, or a misspelled `streamId` would subscribe to every stream. */
const toArguments = <S extends Schema.ConstraintDecoder<unknown>>(schema: S) => {
  const parseOptions = { onExcessProperty: "error" } as const;
  const toJsonSchema = () => ({ ...Schema.toJsonSchemaDocument(schema, parseOptions).schema });

  return {
    "~standard": {
      ...Schema.toStandardSchemaV1(schema, { parseOptions })["~standard"],
      jsonSchema: { input: toJsonSchema, output: toJsonSchema },
    },
  };
};

const toEventsError = (error: MessageLayerDomainError): Error =>
  Match.value(error).pipe(
    Match.tag("PermissionDeniedError", (err) => new EventsError("forbidden", err.message)),
    Match.tag("ResourceNotFoundError", (err) => new EventsError("notFound", err.message)),
    Match.tag("ValidationFailedError", (err) => new EventsError("invalidParams", err.message)),
    Match.tag("DatabaseError", "StorageError", "TransportError", () => new Error("unexpected error")),
    Match.exhaustive,
  );

const principalOf = (ctx: ServerContext): string =>
  JSON.stringify(ctx.http?.authInfo?.extra?.principal);

const toResult = <Data>(page: FeedPage<Data>): EventResult<Data> => ({
  events: page.events.map(({ id, createdAt, data }) => ({
    eventId: id,
    timestamp: createdAt,
    data,
  })),
  cursor: page.cursor,
  hasMore: page.hasMore,
  truncated: page.truncated,
});

const schemas = {
  message: {
    inputSchema: toArguments(MessageArgumentsSchema),
    payloadSchema: toStandard(MessagePayloadSchema),
  },
  created: {
    inputSchema: toArguments(PermissionArgumentsSchema),
    payloadSchema: toStandard(PermissionRequestPayloadSchema),
  },
  resolved: {
    inputSchema: toArguments(PermissionArgumentsSchema),
    payloadSchema: toStandard(PermissionResolutionPayloadSchema),
  },
} as const;

type WaitInput<Data, E> = {
  readonly bus: EventBusApi;
  readonly orgId: string;
  readonly eventType: EventType;
  readonly read: Effect.Effect<FeedPage<Data>, E>;
};

/** Reads once, and when there is nothing yet, once more after the org's next event. */
const readOrWait = Effect.fn("mcp.events.read_or_wait")(
  function* <Data, E>({ bus, orgId, eventType, read }: WaitInput<Data, E>) {
    const written = yield* Latch.make();

    // Subscribed before the first read, or a write between the two would go unnoticed.
    yield* Effect.acquireRelease(
      Effect.sync(() =>
        bus.raw.subscribe(
          () => {
            written.openUnsafe();
          },
          { orgId, types: [eventType] },
        ),
      ),
      (unsubscribe) => Effect.sync(unsubscribe),
    );

    const page = yield* read;

    if (page.events.length > 0 || page.hasMore || page.truncated) {
      return page;
    }

    yield* written.await.pipe(Effect.timeoutOption(OTHER_PROCESS_INTERVAL));

    return yield* read;
  },
  Effect.scoped,
);

type FeedArguments = { readonly includeOwn?: boolean };

type FeedReader<Args, Data> = {
  readonly eventType: EventType;
  readonly read: (
    feed: EventFeedApi,
    position: FeedPosition,
    args: Args,
  ) => Effect.Effect<FeedPage<Data>, MessageLayerDomainError>;
};

type EventsDeps = {
  readonly service: MessageLayer;
  readonly reads: Semaphore.Semaphore;
};

const makeCheck = <Args extends FeedArguments, Data>(
  { service, reads }: EventsDeps,
  { eventType, read }: FeedReader<Args, Data>,
) => {
  // A stream keeps one signal for its whole life. Its first read must not wait, or the client
  // would hear that it is subscribed only once something happens.
  const started = new WeakSet<AbortSignal>();

  return async (
    ctx: CheckContext,
    args: Args,
    cursor: string | null,
  ): Promise<EventResult<Data>> => {
    // The SDK drops events older than `maxAgeMs` as of the end of a read, so one that waited could
    // return an event that has become too old meanwhile.
    const waits = ctx.mode === "push" && ctx.maxAgeMs === undefined && started.has(ctx.signal);

    started.add(ctx.signal);

    const exit = await service.runtime.runPromiseExit(
      Effect.gen(function* () {
        const feed = yield* EventFeedService;
        const bus = yield* EventBusService;

        const { principal, maxEvents } = yield* Effect.orDie(
          Schema.decodeUnknownEffect(CheckContextSchema)(ctx),
        );

        const page = reads.withPermit(
          read(
            feed,
            {
              principal: { ...principal, scopes: [...principal.scopes] },
              after: cursor,
              limit: maxEvents,
              includeOwn: args.includeOwn === true,
            },
            args,
          ),
        );

        return yield* waits
          ? readOrWait({ bus, orgId: principal.orgId, eventType, read: page })
          : page;
      }).pipe(
        Effect.tapError(logInternalError("MCP event read failed")),
        logDefects,
        Effect.withSpan("mcp.events.check", { attributes: { eventType, mode: ctx.mode } }),
      ),
      { signal: ctx.signal },
    );

    if (Exit.isSuccess(exit)) {
      return toResult(exit.value);
    }

    throw Cause.findErrorOption(exit.cause).pipe(
      Option.match({ onNone: () => new Error("unexpected error"), onSome: toEventsError }),
    );
  };
};

const registerEvents = (deps: EventsDeps, events: EventsExtension): void => {
  for (const { name, description } of messageEvents) {
    events.registerEvent(name, {
      description,
      ...schemas.message,
      check: makeCheck(deps, {
        eventType: name,
        read: (
          feed,
          position,
          { streamId, notificationLevel }: typeof MessageArgumentsSchema.Type,
        ) => feed.readMessages({ ...position, eventType: name, streamId, notificationLevel }),
      }),
    });
  }

  events.registerEvent("permission_request.created", {
    description:
      "An actor asked for a permission. Sent to actors with grant:create. Others get only their own requests, with includeOwn.",
    ...schemas.created,
    check: makeCheck(deps, {
      eventType: "permission_request.created",
      read: (feed, position) => feed.readCreatedRequests(position),
    }),
  });

  events.registerEvent("permission_request.resolved", {
    description:
      "A permission request was approved or denied. Sent to its requester and to actors with grant:create.",
    ...schemas.resolved,
    check: makeCheck(deps, {
      eventType: "permission_request.resolved",
      read: (feed, position) => feed.readResolvedRequests(position),
    }),
  });
};

export type McpEventsHandler = {
  readonly fetch: (request: Request, principal: Principal) => Promise<Response>;
  readonly close: () => Promise<void>;
};

/** Serves the `events/*` methods, which Effect's MCP server has no hook for. */
export const createMcpEventsHandler = (
  service: MessageLayer,
  info: { readonly name: string; readonly version: string },
): McpEventsHandler => {
  const events = new EventsExtension({
    getPrincipal: principalOf,
    checkIntervalMs: READ_INTERVAL_MS,
  });

  registerEvents({ service, reads: Semaphore.makeUnsafe(CONCURRENT_READS) }, events);

  const handler = createMcpHandler(() => new McpServer(info, { extensions: [events] }), {
    legacy: "reject",
  });

  return {
    fetch: async (request, principal) =>
      handler.fetch(request, {
        authInfo: {
          token: "",
          clientId: principal.actorId,
          scopes: principal.scopes,
          extra: { principal },
        },
      }),
    close: handler.close,
  };
};
