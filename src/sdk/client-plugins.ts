import { Effect, Redacted, Schema } from "effect";
import {
  MemoryHitSchema,
  MemoryUnitSchema,
  SearchHitSchema,
  SearchSuggestionSchema,
  WebhookSubscriptionSchema,
} from "./schemas.js";
import type { SdkTransport } from "./transport.js";
import type {
  MemoryHit,
  MemoryUnit,
  SearchEntityType,
  SearchHit,
  SearchSuggestion,
  WebhookSubscription,
  WebhookSubscriptionInput,
} from "./types.js";

type MemorySearchResult = {
  readonly query: string;
  readonly hits: MemoryHit[];
  readonly degraded: boolean;
};

type SearchResult = {
  readonly query: string;
  readonly hits: SearchHit[];
  readonly degraded: boolean;
};

type SearchSuggestResult = {
  readonly query: string;
  readonly suggestions: SearchSuggestion[];
};

const MemoryUnitsResponseSchema = Schema.Struct({
  units: Schema.Array(MemoryUnitSchema),
});

const MemoryUnitResponseSchema = Schema.Struct({
  unit: MemoryUnitSchema,
});

const MemorySearchResponseSchema = Schema.Struct({
  query: Schema.String,
  hits: Schema.Array(MemoryHitSchema),
  degraded: Schema.Boolean,
});

const SearchResponseSchema = Schema.Struct({
  query: Schema.String,
  hits: Schema.Array(SearchHitSchema),
  degraded: Schema.Boolean,
});

const SearchSuggestResponseSchema = Schema.Struct({
  query: Schema.String,
  suggestions: Schema.Array(SearchSuggestionSchema),
});

const WebhookSubscriptionsResponseSchema = Schema.Struct({
  subscriptions: Schema.Array(WebhookSubscriptionSchema),
});

const CreateWebhookSubscriptionResponseSchema = Schema.Struct({
  subscriptionId: Schema.String,
});

export const buildMemoryOperations = <E>(transport: SdkTransport<E>) => ({
  listMemory: (streamId: string) =>
    transport
      .requestJson(
        `/v1/memory?streamId=${encodeURIComponent(streamId)}`,
        MemoryUnitsResponseSchema,
      )
      .pipe(
        Effect.map((result): MemoryUnit[] => [...result.units]),
        Effect.withSpan("message_layer.list_memory", { attributes: { streamId } }),
      ),

  listPromotedMemory: () =>
    transport.requestJson("/v1/memory?promoted=true", MemoryUnitsResponseSchema).pipe(
      Effect.map((result): MemoryUnit[] => [...result.units]),
      Effect.withSpan("message_layer.list_promoted_memory"),
    ),

  searchMemory: (
    query: string,
    options?: { readonly streamId?: string; readonly limit?: number },
  ) => {
    const params = new URLSearchParams({ q: query });

    if (options?.streamId !== undefined && options.streamId.length > 0) {
      params.set("streamId", options.streamId);
    }

    if (options?.limit !== undefined) {
      params.set("limit", String(options.limit));
    }

    return transport
      .requestJson(`/v1/memory/search?${params.toString()}`, MemorySearchResponseSchema)
      .pipe(
        Effect.map((result): MemorySearchResult => ({
          query: result.query,
          hits: [...result.hits],
          degraded: result.degraded,
        })),
        Effect.withSpan("message_layer.search_memory"),
      );
  },

  getMemory: (memoryId: string) =>
    transport.requestJson(`/v1/memory/${memoryId}`, MemoryUnitResponseSchema).pipe(
      Effect.map((result): MemoryUnit => result.unit),
      Effect.withSpan("message_layer.get_memory", { attributes: { memoryId } }),
    ),

  promoteMemory: (memoryId: string, summary?: string) =>
    transport
      .requestJson(`/v1/memory/${memoryId}/promote`, MemoryUnitResponseSchema, {
        method: "POST",
        body: { summary },
      })
      .pipe(
        Effect.map((result): MemoryUnit => result.unit),
        Effect.withSpan("message_layer.promote_memory", { attributes: { memoryId } }),
      ),
});

export const buildSearchOperations = <E>(transport: SdkTransport<E>) => ({
  search: (
    query: string,
    options?: {
      readonly entityTypes?: readonly SearchEntityType[];
      readonly streamId?: string;
      readonly actorType?: "human" | "agent" | "app";
      readonly limit?: number;
    },
  ) => {
    const params = new URLSearchParams({ q: query });

    if (options?.entityTypes !== undefined && options.entityTypes.length > 0) {
      params.set("entityTypes", options.entityTypes.join(","));
    }

    if (options?.streamId !== undefined && options.streamId.length > 0) {
      params.set("streamId", options.streamId);
    }

    if (options?.actorType !== undefined) {
      params.set("actorType", options.actorType);
    }

    if (options?.limit !== undefined) {
      params.set("limit", String(options.limit));
    }

    return transport.requestJson(`/v1/search?${params.toString()}`, SearchResponseSchema).pipe(
      Effect.map((result): SearchResult => ({
        query: result.query,
        hits: [...result.hits],
        degraded: result.degraded,
      })),
      Effect.withSpan("message_layer.search"),
    );
  },

  searchSuggest: (query: string, options?: { readonly limit?: number }) => {
    const params = new URLSearchParams({ q: query });

    if (options?.limit !== undefined) {
      params.set("limit", String(options.limit));
    }

    return transport
      .requestJson(`/v1/search/suggest?${params.toString()}`, SearchSuggestResponseSchema)
      .pipe(
        Effect.map((result): SearchSuggestResult => ({
          query: result.query,
          suggestions: [...result.suggestions],
        })),
        Effect.withSpan("message_layer.search_suggest"),
      );
  },
});

export const buildWebhookOperations = <E>(transport: SdkTransport<E>) => ({
  listWebhookSubscriptions: () =>
    transport
      .requestJson(
        "/v1/webhooks/subscriptions?includeDisabled=true",
        WebhookSubscriptionsResponseSchema,
      )
      .pipe(
        Effect.map((result): WebhookSubscription[] => [...result.subscriptions]),
        Effect.withSpan("message_layer.list_webhook_subscriptions"),
      ),

  createWebhookSubscription: (
    input: Omit<WebhookSubscriptionInput, "secret"> & {
      readonly secret?: Redacted.Redacted | undefined;
    },
  ) =>
    transport
      .requestJson("/v1/webhooks/subscriptions", CreateWebhookSubscriptionResponseSchema, {
        method: "POST",
        body: {
          endpoint: input.endpoint,
          eventTypes: input.eventTypes,
          streamId: input.streamId ?? null,
          notificationLevel: input.notificationLevel,
          secret: input.secret === undefined ? undefined : Redacted.value(input.secret),
        },
      })
      .pipe(Effect.withSpan("message_layer.create_webhook_subscription")),

  setWebhookSubscriptionEnabled: (subscriptionId: string, enabled: boolean) =>
    transport
      .requestVoid(`/v1/webhooks/subscriptions/${subscriptionId}`, {
        method: "PATCH",
        body: { enabled },
      })
      .pipe(
        Effect.withSpan("message_layer.set_webhook_subscription_enabled", {
          attributes: { subscriptionId, enabled },
        }),
      ),
});
