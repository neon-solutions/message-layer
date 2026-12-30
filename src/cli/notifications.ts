import { Argument, Command, Flag } from "effect/cli";
import { actorTypes, anyStreamId, levels, optional, text } from "./params.js";
import { path, requestAndPrint } from "./request.js";

const level = Argument.Literals("level", levels).pipe(
  Argument.withDescription("all, mentions (messages that mention you or call your commands) or none"),
);

const streamId = text("stream-id", "A channel with its threads, or one thread. Default: the whole org");

const actorType = optional(
  Flag.Literals("actor-type", actorTypes).pipe(
    Flag.withDescription("Only for this type. Default: every actor"),
  ),
);

const put = (kind: "defaults" | "settings", body: Parameters<typeof requestAndPrint>[0]["body"]) =>
  requestAndPrint({ method: "PUT", path: `/v1/notifications/${kind}`, body });

export const notifications = Command.make("notifications").pipe(
  Command.withDescription("What is pushed to you and counts as unread"),
  Command.withSubcommands([
    Command.make("list", {}, () => requestAndPrint({ path: "/v1/notifications" })).pipe(
      Command.withDescription("List your settings and the defaults"),
    ),
    Command.make("show", { streamId: anyStreamId }, (input) =>
      requestAndPrint({ path: path`/v1/streams/${input.streamId}/notifications` }),
    ).pipe(Command.withDescription("Show the level that applies to you in a stream")),
    Command.make("set", { level, streamId }, (body) => put("settings", body)).pipe(
      Command.withDescription("Choose what you are notified of. Goes before every default"),
    ),
    Command.make("unset", { streamId }, (body) => put("settings", { ...body, level: null })).pipe(
      Command.withDescription("Remove your setting"),
    ),
    Command.make("set-default", { level, streamId, actorType }, (body) =>
      put("defaults", body),
    ).pipe(Command.withDescription("Choose what actors without a setting are notified of")),
    Command.make("unset-default", { streamId, actorType }, (body) =>
      put("defaults", { ...body, level: null }),
    ).pipe(Command.withDescription("Remove a default")),
  ]),
);
