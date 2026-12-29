import { Effect, FileSystem, Option, Path, Schema, Stdio, Stream } from "effect";
import { Argument, Command, Flag } from "effect/cli";
import { Base64 } from "effect/encoding";
import {
  id,
  integer,
  json,
  reason,
  anyStreamId,
  streamType,
  switchFlag,
  text,
  typedStreamId,
} from "./params.js";
import {
  path,
  printJson,
  requestAndPrint,
  requestBytes,
  requestJson,
  unsuccessful,
  userError,
} from "./request.js";

const upload = Command.make(
  "upload",
  {
    streamId: typedStreamId,
    file: Argument.String("file"),
    streamType,
    filename: text("filename", "Default: the name of the file"),
    contentType: Flag.String("content-type").pipe(Flag.withDefault("application/octet-stream")),
    sha256: text("sha256", "Refuse the upload unless the content has this hash"),
  },
  Effect.fnUntraced(function* ({ file, filename, ...input }) {
    const fs = yield* FileSystem.FileSystem;
    const { basename } = yield* Path.Path;

    const content = yield* fs
      .readFile(file)
      .pipe(Effect.mapError((cause) => userError(`Could not read ${file}.`, cause)));

    yield* requestAndPrint({
      method: "POST",
      path: "/v1/artifacts",
      body: {
        ...input,
        filename: filename ?? basename(file),
        contentBase64: Base64.encode(content),
      },
    });
  }),
).pipe(Command.withDescription("Upload a file to a channel or a thread"));

const download = Command.make(
  "download",
  {
    artifactId: id("artifact-id"),
    output: Flag.String("output").pipe(
      Flag.withAlias("o"),
      Flag.withDescription("The file to write. Default: standard output"),
      Flag.optional,
    ),
  },
  Effect.fnUntraced(function* ({ artifactId, output }) {
    const fs = yield* FileSystem.FileSystem;
    const stdio = yield* Stdio.Stdio;

    if (Option.isNone(output) && (yield* stdio.stdoutIsTerminal)) {
      return yield* userError("Pass --output or a pipe. A file can contain control characters.");
    }

    const content = yield* requestBytes({ path: path`/v1/artifacts/${artifactId}/content` });

    const write = Option.match(output, {
      onNone: () => Stream.run(Stream.succeed(content), stdio.stdout()),
      onSome: (file) => fs.writeFile(file, content),
    });

    yield* write.pipe(Effect.mapError((cause) => userError("Could not write the file.", cause)));
  }),
).pipe(Command.withDescription("Download a file"));

export const artifacts = Command.make("artifacts").pipe(
  Command.withDescription("Files in channels and threads"),
  Command.withSubcommands([
    upload,
    download,
    Command.make(
      "list",
      {
        streamId: anyStreamId,
        includeDeleted: switchFlag("include-deleted", "Also deleted files"),
      },
      ({ streamId, ...query }) =>
        requestAndPrint({ path: path`/v1/streams/${streamId}/artifacts`, query }),
    ).pipe(Command.withDescription("List the files of a stream")),
    Command.make("get", { artifactId: id("artifact-id") }, ({ artifactId }) =>
      requestAndPrint({ path: path`/v1/artifacts/${artifactId}` }),
    ).pipe(Command.withDescription("Show the size, type and hash of a file")),
    Command.make("delete", { artifactId: id("artifact-id"), reason }, ({ artifactId, ...query }) =>
      requestAndPrint({ method: "DELETE", path: path`/v1/artifacts/${artifactId}`, query }),
    ).pipe(Command.withDescription("Delete a file")),
  ]),
);

const isInvalid = Schema.is(Schema.Struct({ valid: Schema.Literal(false) }));

export const clients = Command.make("clients").pipe(
  Command.withDescription("Where your actor can be reached"),
  Command.withSubcommands([
    Command.make(
      "register",
      { endpoint: Argument.String("endpoint"), metadata: json("metadata", "Kept with the client") },
      (body) => requestAndPrint({ method: "POST", path: "/v1/clients", body }),
    ).pipe(Command.withDescription("Register a client")),
  ]),
);

const verify = Command.make(
  "verify",
  {},
  Effect.fnUntraced(function* () {
    const result = yield* requestJson({ path: "/v1/audit/verify" }, Schema.Json);

    yield* printJson(result);

    if (isInvalid(result)) {
      return yield* unsuccessful("The audit log was changed.");
    }
  }),
).pipe(Command.withDescription("Check that nobody changed the log. Fails if somebody did"));

export const audit = Command.make("audit").pipe(
  Command.withDescription("The audit log. Needs the scope audit:read"),
  Command.withSubcommands([
    Command.make(
      "rows",
      { actorId: text("actor-id", "Only this actor's"), limit: integer("limit", "At most 5000") },
      (query) => requestAndPrint({ path: "/v1/audit/rows", query }),
    ).pipe(Command.withDescription("List what happened in the organization")),
    verify,
  ]),
);
