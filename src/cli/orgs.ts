import { Argument, Command, Flag } from "effect/cli";
import { Effect } from "effect";
import { readConnection, requirePrincipal } from "./connection.js";
import { actorTypes, defaultLevel, id, reason, visibility } from "./params.js";
import { path, printJson, requestAndPrint } from "./request.js";

export const whoami = Command.make("whoami", {}, () =>
  readConnection.pipe(Effect.flatMap(requirePrincipal), Effect.flatMap(printJson)),
).pipe(Command.withDescription("Show the principal that the other commands act as"));

export const health = Command.make("health", {}, () =>
  requestAndPrint({ path: "/health", needsPrincipal: false }),
).pipe(Command.withDescription("Check that the server answers"));

export const orgs = Command.make("orgs").pipe(
  Command.withDescription("Organizations"),
  Command.withSubcommands([
    Command.make("create", { name: Argument.String("name") }, (body) =>
      requestAndPrint({ method: "POST", path: "/v1/orgs", body, needsPrincipal: false }),
    ).pipe(Command.withDescription("Create an organization. Needs no principal")),
    Command.make("delete", { orgId: id("org-id") }, ({ orgId }) =>
      requestAndPrint({ method: "DELETE", path: path`/v1/orgs/${orgId}` }),
    ).pipe(Command.withDescription("Delete an organization and everything in it")),
  ]),
);

export const actors = Command.make("actors").pipe(
  Command.withDescription("Humans, agents and apps"),
  Command.withSubcommands([
    Command.make("list", {}, () => requestAndPrint({ path: "/v1/actors" })).pipe(
      Command.withDescription("List the actors of the organization"),
    ),
    Command.make(
      "create",
      {
        displayName: Argument.String("display-name"),
        orgId: Flag.String("org-id"),
        actorType: Flag.Literals("actor-type", actorTypes),
      },
      (body) =>
        requestAndPrint({ method: "POST", path: "/v1/actors", body, needsPrincipal: false }),
    ).pipe(Command.withDescription("Create an actor. Needs no principal")),
    Command.make("grants", { actorId: id("actor-id") }, ({ actorId }) =>
      requestAndPrint({ path: path`/v1/actors/${actorId}/grants` }),
    ).pipe(Command.withDescription("List the grants that an actor can use")),
    Command.make(
      "revoke-grants",
      { actorId: id("actor-id"), reason },
      ({ actorId, ...body }) =>
        requestAndPrint({ method: "POST", path: path`/v1/actors/${actorId}/revoke-grants`, body }),
    ).pipe(Command.withDescription("Revoke every grant of an actor")),
  ]),
);

export const members = Command.make("members").pipe(
  Command.withDescription("Members of the organization with their roles"),
  Command.withSubcommands([
    Command.make("list", {}, () => requestAndPrint({ path: "/v1/members" })).pipe(
      Command.withDescription("List the members"),
    ),
  ]),
);

export const channels = Command.make("channels").pipe(
  Command.withDescription("Channels and who is in them"),
  Command.withSubcommands([
    Command.make("list", {}, () => requestAndPrint({ path: "/v1/channels" })).pipe(
      Command.withDescription("List the channels you can read"),
    ),
    Command.make(
      "create",
      { name: Argument.String("name"), visibility, notificationLevel: defaultLevel },
      (body) => requestAndPrint({ method: "POST", path: "/v1/channels", body }),
    ).pipe(Command.withDescription("Create a channel")),
    Command.make("delete", { channelId: id("channel-id") }, ({ channelId }) =>
      requestAndPrint({ method: "DELETE", path: path`/v1/channels/${channelId}` }),
    ).pipe(Command.withDescription("Delete a channel")),
    Command.make("members", { channelId: id("channel-id") }, ({ channelId }) =>
      requestAndPrint({ path: path`/v1/channels/${channelId}/members` }),
    ).pipe(Command.withDescription("List the members of a channel")),
    Command.make(
      "add-member",
      {
        channelId: id("channel-id"),
        actorId: id("actor-id"),
        role: Flag.String("role").pipe(Flag.withDefault("member")),
      },
      ({ channelId, ...body }) =>
        requestAndPrint({ method: "POST", path: path`/v1/channels/${channelId}/members`, body }),
    ).pipe(Command.withDescription("Add an actor to a channel")),
    Command.make(
      "remove-member",
      { channelId: id("channel-id"), actorId: id("actor-id") },
      ({ channelId, actorId }) =>
        requestAndPrint({
          method: "DELETE",
          path: path`/v1/channels/${channelId}/members/${actorId}`,
        }),
    ).pipe(Command.withDescription("Remove an actor from a channel")),
  ]),
);

export const threads = Command.make("threads").pipe(
  Command.withDescription("Threads of a channel"),
  Command.withSubcommands([
    Command.make("list", { channelId: id("channel-id") }, ({ channelId }) =>
      requestAndPrint({ path: path`/v1/channels/${channelId}/threads` }),
    ).pipe(Command.withDescription("List the threads of a channel")),
    Command.make(
      "create",
      {
        channelId: id("channel-id"),
        parentMessageId: Argument.String("parent-message-id"),
        visibility,
        notificationLevel: defaultLevel,
      },
      (body) => requestAndPrint({ method: "POST", path: "/v1/threads", body }),
    ).pipe(Command.withDescription("Start a thread on a message")),
  ]),
);

