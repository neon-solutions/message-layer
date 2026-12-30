import { Effect } from "effect";
import { QueryMessagesResponseSchema, UnreadSummaryResponseSchema } from "./schemas.js";
import type { SdkTransport } from "./transport.js";
import type {
  MessageQueryFilter,
  QueryMessagesOptions,
  QueryMessagesResult,
  UnreadSummaryOptions,
  UnreadSummaryResult,
} from "./types.js";

const isEmptyArrayFilter = (filter: MessageQueryFilter): boolean =>
  (filter.streamIds !== undefined && filter.streamIds.length === 0) ||
  (filter.streamTypes !== undefined && filter.streamTypes.length === 0) ||
  (filter.partTypes !== undefined && filter.partTypes.length === 0);

const optionalPairs = (
  entries: readonly (readonly [string, string | undefined])[],
): [string, string][] =>
  entries.flatMap(([key, value]) => (value === undefined ? [] : [[key, value]]));

const repeatedPairs = (
  entries: readonly (readonly [string, readonly string[] | undefined])[],
): [string, string][] =>
  entries.flatMap(([key, values]) =>
    values === undefined ? [] : values.map((value): [string, string] => [key, value]),
  );

const buildFilterPairs = (filter: MessageQueryFilter): [string, string][] => [
  ...optionalPairs([
    ["scope", filter.scope],
    ["channelId", filter.channelId],
    ["authorActorId", filter.authorActorId],
    ["excludeActorId", filter.excludeActorId],
    ["excludeSelf", filter.excludeSelf === undefined ? undefined : String(filter.excludeSelf)],
    ["mentionedActorId", filter.mentionedActorId],
    ["commandOwnerActorId", filter.commandOwnerActorId],
    ["commandName", filter.commandName],
    ["targetActorId", filter.targetActorId],
    ["since", filter.since],
    ["until", filter.until],
    ["notificationLevel", filter.notificationLevel],
    [
      "includeRedacted",
      filter.includeRedacted === undefined ? undefined : String(filter.includeRedacted),
    ],
  ]),
  ...repeatedPairs([
    ["streamId", filter.streamIds],
    ["streamType", filter.streamTypes],
    ["partType", filter.partTypes],
  ]),
];

export const pageQuery = (options: {
  readonly afterSeq?: number | undefined;
  readonly limit?: number | undefined;
}): string => {
  const params = new URLSearchParams();

  if (options.afterSeq !== undefined) {
    params.set("afterSeq", String(options.afterSeq));
  }

  if (options.limit !== undefined) {
    params.set("limit", String(options.limit));
  }

  const qs = params.toString();

  return qs.length > 0 ? `?${qs}` : "";
};

export const buildQueryOperations = <E>(transport: SdkTransport<E>) => ({
  queryMessages: (options: QueryMessagesOptions = {}) => {
    if (isEmptyArrayFilter(options)) {
      return Effect.succeed<QueryMessagesResult>({
        messages: [],
        nextCursor: null,
        hasMore: false,
      }).pipe(Effect.withSpan("message_layer.query_messages"));
    }

    const pairs = [
      ...buildFilterPairs(options),
      ...optionalPairs([
        ["unread", options.unread],
        ["order", options.order],
        ["cursor", options.cursor],
        ["limit", options.limit === undefined ? undefined : String(options.limit)],
      ]),
    ];

    const qs = new URLSearchParams(pairs).toString();

    return transport
      .requestJson(`/v1/messages${qs.length > 0 ? `?${qs}` : ""}`, QueryMessagesResponseSchema)
      .pipe(
        Effect.map(
          (result): QueryMessagesResult => ({
            messages: [...result.messages],
            nextCursor: result.nextCursor,
            hasMore: result.hasMore,
          }),
        ),
        Effect.withSpan("message_layer.query_messages"),
      );
  },

  getUnreadSummary: (options: UnreadSummaryOptions = {}) => {
    if (isEmptyArrayFilter(options)) {
      return Effect.succeed<UnreadSummaryResult>({
        unread: options.unread ?? "seen",
        totalUnread: 0,
        totalStreams: 0,
        streams: [],
      }).pipe(Effect.withSpan("message_layer.get_unread_summary"));
    }

    const pairs = [
      ...buildFilterPairs(options),
      ...optionalPairs([
        ["unread", options.unread],
        ["limit", options.limit === undefined ? undefined : String(options.limit)],
      ]),
    ];

    const qs = new URLSearchParams(pairs).toString();

    return transport
      .requestJson(`/v1/unread${qs.length > 0 ? `?${qs}` : ""}`, UnreadSummaryResponseSchema)
      .pipe(
        Effect.map(
          (result): UnreadSummaryResult => ({
            unread: result.unread,
            totalUnread: result.totalUnread,
            totalStreams: result.totalStreams,
            streams: [...result.streams],
          }),
        ),
        Effect.withSpan("message_layer.get_unread_summary"),
      );
  },
});
