import { Config, Effect, Option, Redacted } from "effect";
import { Argument, Command, Flag } from "effect/cli";
import { ActorTypeSchema } from "../core/schemas.js";
import { SEARCH_ENTITY_VALUES } from "../plugins/search/schemas.js";
import { anyJson, id, levelOverride, limit, list, optional, switchFlag, text } from "./params.js";
import { path, requestAndPrint, userError } from "./request.js";

const query = Argument.String("query");

export const memory = Command.make("memory").pipe(
  Command.withDescription("What was remembered from messages. Needs the server's memory plugin"),
  Command.withSubcommands([
    Command.make(
      "list",
      {
        streamId: text("stream-id", "From this stream. Needed without --promoted"),
        promoted: switchFlag("promoted", "Only what everyone in the organization can read"),
      },
      (params) => requestAndPrint({ path: "/v1/memory", query: params }),
    ).pipe(Command.withDescription("List memories")),
    Command.make(
      "search",
      { q: query, streamId: text("stream-id", "From this stream"), limit },
      (params) => requestAndPrint({ path: "/v1/memory/search", query: params }),
    ).pipe(Command.withDescription("Search memories")),
    Command.make("get", { memoryId: id("memory-id") }, ({ memoryId }) =>
      requestAndPrint({ path: path`/v1/memory/${memoryId}` }),
    ).pipe(Command.withDescription("Show a memory")),
    Command.make(
      "promote",
      { memoryId: id("memory-id"), summary: text("summary", "What the organization will read") },
      ({ memoryId, ...body }) =>
        requestAndPrint({ method: "POST", path: path`/v1/memory/${memoryId}/promote`, body }),
    ).pipe(Command.withDescription("Make a memory readable for the organization")),
  ]),
);

export const search = Command.make("search").pipe(
  Command.withDescription("Search everything you can read. Needs the server's search plugin"),
  Command.withSubcommands([
    Command.make(
      "query",
      {
        q: query,
        entityTypes: list(
          Flag.Literals("entity-type", SEARCH_ENTITY_VALUES).pipe(
            Flag.withDescription("Repeat for several"),
          ),
        ),
        streamId: text("stream-id", "In this stream"),
        actorType: optional(Flag.Literals("actor-type", ActorTypeSchema.literals)),
        limit,
      },
      (params) =>
        requestAndPrint({
          path: "/v1/search",
          query: { ...params, entityTypes: params.entityTypes?.join(",") },
        }),
    ).pipe(Command.withDescription("Search by words")),
    Command.make("suggest", { q: query, limit }, (params) =>
      requestAndPrint({ path: "/v1/search/suggest", query: params }),
    ).pipe(Command.withDescription("Complete the name of an actor, a channel or a thread")),
  ]),
);

const setEnabled = (name: string, description: string, enabled: boolean) =>
  Command.make(name, { subscriptionId: id("subscription-id") }, ({ subscriptionId }) =>
    requestAndPrint({
      method: "PATCH",
      path: path`/v1/webhooks/subscriptions/${subscriptionId}`,
      body: { enabled },
    }),
  ).pipe(Command.withDescription(description));

const createWebhook = Command.make(
  "create",
  {
    endpoint: Argument.String("endpoint"),
    eventTypes: Flag.String("event-type").pipe(
      Flag.withDescription("Such as message.appended. Repeat for several"),
      Flag.atLeast(1),
    ),
    streamId: text("stream-id", "Only this stream"),
    notificationLevel: levelOverride,
  },
  Effect.fnUntraced(function* (input) {
    // No flag: other users of the machine can read the arguments of a process.
    const secret = yield* Config.Redacted("MESSAGE_LAYER_WEBHOOK_SECRET").pipe(Config.option);

    yield* requestAndPrint({
      method: "POST",
      path: "/v1/webhooks/subscriptions",
      body: { ...input, secret: Option.getOrUndefined(Option.map(secret, Redacted.value)) },
    });
  }),
).pipe(
  Command.withDescription(
    "Send events to a URL. Signed with $MESSAGE_LAYER_WEBHOOK_SECRET, or the server's secret",
  ),
);

export const webhooks = Command.make("webhooks").pipe(
  Command.withDescription("Events by HTTP. Needs the server's webhooks plugin"),
  Command.withSubcommands([
    createWebhook,
    Command.make(
      "list",
      { includeDisabled: switchFlag("include-disabled", "Also disabled ones") },
      (params) => requestAndPrint({ path: "/v1/webhooks/subscriptions", query: params }),
    ).pipe(Command.withDescription("List the subscriptions")),
    setEnabled("enable", "Send events again", true),
    setEnabled("disable", "Stop sending events", false),
  ]),
);

export const api = Command.make(
  "api",
  {
    path: Argument.String("path").pipe(
      Argument.withDescription("With its query, such as /health/meta"),
      Argument.filter((value) => value.startsWith("/"), () => "a path that starts with /"),
    ),
    method: Flag.Literals("method", ["GET", "POST", "PUT", "PATCH", "DELETE"]).pipe(
      Flag.withDescription("Needed with --body"),
      Flag.withAlias("X"),
      Flag.withDefault("GET"),
    ),
    body: anyJson("body", "The JSON body"),
  },
  (request) =>
    request.method === "GET" && request.body !== undefined
      ? Effect.fail(userError("A GET request has no body. Pass --method POST."))
      : requestAndPrint({ ...request, needsPrincipal: false }),
).pipe(Command.withDescription("Call any JSON route, such as one that a plugin adds"));

