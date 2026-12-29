import { Duration, Effect, Option, Ref, Schedule, Schema } from "effect";
import { Argument, Command, Flag } from "effect/cli";
import { PermissionRequestStatusSchema } from "../core/schemas.js";
import { id, integer, json, optional, text } from "./params.js";
import {
  path,
  printJson,
  requestAndPrint,
  requestJson,
  unsuccessful,
  userError,
} from "./request.js";

const expiresAt = text("expires-at", "ISO 8601 time. Default: never");

const maxUses = integer("max-uses", "Default: no limit");

const resourceType = Flag.String("resource-type").pipe(
  Flag.withDescription("org, channel, thread or a type of your own"),
);

const resourceId = text("resource-id", "The channel or thread. Leave it out for org");

const notes = text("notes", "Kept with the answer");

export const grants = Command.make("grants").pipe(
  Command.withDescription("What actors may do"),
  Command.withSubcommands([
    Command.make(
      "create",
      {
        actorId: Argument.String("actor-id"),
        capability: Argument.String("capability"),
        resourceType,
        resourceId,
        expiresAt,
        maxUses,
        constraints: json("constraints", "Kept with the grant"),
      },
      (body) => requestAndPrint({ method: "POST", path: "/v1/grants", body }),
    ).pipe(Command.withDescription("Give an actor a capability")),
    Command.make("revoke", { grantId: id("grant-id") }, ({ grantId }) =>
      requestAndPrint({ method: "POST", path: path`/v1/grants/${grantId}/revoke` }),
    ).pipe(Command.withDescription("Take a grant back")),
    Command.make(
      "check",
      { actorId: Argument.String("actor-id"), capability: Argument.String("capability") },
      (query) => requestAndPrint({ path: "/v1/grants/check", query }),
    ).pipe(Command.withDescription("Check whether an actor has a grant for a capability")),
  ]),
);

const RequestSchema = Schema.Struct({
  request: Schema.StructWithRest(
    Schema.Struct({ status: PermissionRequestStatusSchema }),
    [Schema.Record(Schema.String, Schema.Json)],
  ),
});

const wait = Command.make(
  "wait",
  {
    requestId: id("request-id"),
    timeout: Flag.Int("timeout").pipe(Flag.withDescription("Seconds"), Flag.withDefault(300)),
  },
  Effect.fnUntraced(function* ({ requestId, timeout }) {
    const latest = yield* Ref.make(Option.none<typeof RequestSchema.Type>());

    yield* requestJson({ path: path`/v1/permission-requests/${requestId}` }, RequestSchema).pipe(
      Effect.tap((answer) => Ref.set(latest, Option.some(answer))),
      Effect.repeat({
        while: ({ request }) => request.status === "open",
        schedule: Schedule.spaced("2 seconds"),
      }),
      Effect.timeoutOption(Duration.seconds(timeout)),
    );

    const result = yield* Effect.flatMap(Ref.get(latest), Effect.fromOption).pipe(
      Effect.mapError(() => userError(`The server did not answer within ${timeout} seconds.`)),
    );

    yield* printJson(result);

    if (result.request.status !== "approved") {
      return yield* unsuccessful(
        result.request.status === "open"
          ? `Nobody answered within ${timeout} seconds.`
          : "The request was denied.",
      );
    }
  }),
).pipe(Command.withDescription("Wait for the answer. Fails unless it is approved"));

export const permissionRequests = Command.make("permission-requests").pipe(
  Command.withDescription("Ask for permissions and answer requests"),
  Command.withSubcommands([
    Command.make("list", { actorId: text("actor-id", "Only this actor's") }, (query) =>
      requestAndPrint({ path: "/v1/permission-requests", query }),
    ).pipe(Command.withDescription("List the open requests")),
    Command.make("get", { requestId: id("request-id") }, ({ requestId }) =>
      requestAndPrint({ path: path`/v1/permission-requests/${requestId}` }),
    ).pipe(Command.withDescription("Show a request")),
    Command.make(
      "create",
      {
        action: Argument.String("action").pipe(
          Argument.withDescription("The capability, such as message:append"),
        ),
        resourceType,
        resourceId,
        context: json("context", "For whoever answers"),
      },
      (body) => requestAndPrint({ method: "POST", path: "/v1/permission-requests", body }),
    ).pipe(Command.withDescription("Ask for a permission")),
    Command.make(
      "approve",
      { requestId: id("request-id"), notes, expiresAt, maxUses },
      ({ requestId, ...body }) =>
        requestAndPrint({
          method: "POST",
          path: path`/v1/permission-requests/${requestId}/resolve`,
          body: { ...body, approve: true },
        }),
    ).pipe(Command.withDescription("Approve a request, which creates the grant")),
    Command.make("deny", { requestId: id("request-id"), notes }, ({ requestId, ...body }) =>
      requestAndPrint({
        method: "POST",
        path: path`/v1/permission-requests/${requestId}/resolve`,
        body: { ...body, approve: false },
      }),
    ).pipe(Command.withDescription("Deny a request")),
    wait,
  ]),
);

export const commands = Command.make("commands").pipe(
  Command.withDescription("Slash commands that actors offer"),
  Command.withSubcommands([
    Command.make("list", { channelId: text("channel-id", "Available in this channel") }, (query) =>
      requestAndPrint({ path: "/v1/commands", query }),
    ).pipe(Command.withDescription("List the commands")),
    Command.make(
      "register",
      {
        name: Argument.String("name"),
        description: text("description", "What it does"),
        argsSchema: json("args-schema", "JSON schema of the arguments"),
        channelId: optional(
          Flag.String("channel-id").pipe(Flag.withDescription("Default: the organization")),
        ),
      },
      (body) => requestAndPrint({ method: "POST", path: "/v1/commands", body }),
    ).pipe(Command.withDescription("Offer a command, once somebody approves it")),
    Command.make("delete", { commandId: id("command-id") }, ({ commandId }) =>
      requestAndPrint({ method: "DELETE", path: path`/v1/commands/${commandId}` }),
    ).pipe(Command.withDescription("Remove a command")),
  ]),
);
