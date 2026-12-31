import { Console, Effect, FileSystem, Path, Predicate, Schema } from "effect";
import { CliOutput, Command } from "effect/cli";
import { BaseUrlFlag, PrincipalFlag } from "./connection.js";
import { events } from "./events.js";
import { cursors, messages } from "./messages.js";
import { notifications } from "./notifications.js";
import { actors, channels, health, members, orgs, threads, whoami } from "./orgs.js";
import { commands, grants, permissionRequests } from "./permissions.js";
import { api, memory, search, webhooks } from "./plugins.js";
import { artifacts, audit, clients } from "./records.js";

const messageLayer = Command.make("message-layer").pipe(
  Command.withDescription(
    "Read and write a message-layer server. Prints the JSON that its REST API answers.",
  ),
  Command.withSubcommands([
    whoami,
    messages,
    channels,
    threads,
    events,
    cursors,
    notifications,
    permissionRequests,
    grants,
    actors,
    members,
    orgs,
    commands,
    artifacts,
    search,
    memory,
    webhooks,
    clients,
    audit,
    health,
    api,
  ]),
  Command.withGlobalFlags([BaseUrlFlag, PrincipalFlag]),
);

/** The default prints the whole help to standard output, where a pipe expects JSON. */
const presenter: CliOutput.Presenter = {
  present: (event) =>
    Predicate.isTagged(event, "InvalidInvocation")
      ? Effect.flatMap(CliOutput.Formatter, (formatter) =>
          Console.error(
            `${formatter.formatErrors(event.errors)}\n\nUSAGE\n  ${event.helpDoc.usage}\n\nRun ${event.commandPath.join(" ")} --help for more.`,
          ),
        )
      : CliOutput.defaultPresenter.present(event),
};

const PackageSchema = Schema.fromJsonString(Schema.Struct({ version: Schema.String }));

export const runCli = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const { fromFileUrl } = yield* Path.Path;

  const { version } = yield* fromFileUrl(new URL("../../package.json", import.meta.url)).pipe(
    Effect.flatMap(fs.readFileString),
    Effect.flatMap(Schema.decodeEffect(PackageSchema)),
    Effect.orDie,
  );

  yield* Command.run(messageLayer, { version }).pipe(
    Effect.provideService(CliOutput.Presenter, presenter),
  );
});
