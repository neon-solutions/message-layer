/**
 * This oracle owns the promise that a stored artifact can be downloaded, under the name and with the
 * type and bytes it was uploaded with.
 *
 * ```ts
 * POST /v1/artifacts                { filename: "日本.txt", contentType: "text/plain", … } // 200
 * GET  /v1/artifacts/:id/content    // 200, and its headers name it 日本.txt
 * ```
 *
 * Why wouldn't it be? The name and the type travel in response headers, which hold less than the
 * JSON they were uploaded in: no line breaks, and no character outside Latin-1.
 *
 * The law: a download of an accepted artifact answers with its bytes, its headers name the uploaded
 * filename, and its type is the uploaded one if a header can hold it. Characters that would end the
 * quoted name or show it backwards become `_`. A name beyond Latin-1 comes twice, and any other name
 * once. When it breaks, the file is lost to its readers although the upload succeeded.
 *
 * A name is a row of pieces that each know what the headers make of them, so the model builds the
 * expected name without looking at a header. The driver reads the headers from the socket and has its
 * own parser for them. Not here: what a browser makes of the name, who may download
 * (tests/e2e/hero-flow.test.ts), what an upload refuses, and names or types too long for the
 * client's header limit.
 */
import type { IncomingHttpHeaders } from "node:http";
import { get } from "node:http";
import type { Observation, Verdict } from "@tanstack/oracles";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Arbitrary } from "fast-check";
import { array, constantFrom, record } from "fast-check";
import { afterAll } from "vitest";
import { defaultServerConfig } from "../../src/config.js";
import { startServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

const LAW = "ml-artifact-downloads";

/** `full` is what the headers name, `plain` what a client that knows only `filename` reads. */
const PIECES = {
  word: { text: "report", full: "report", plain: "report" },
  extension: { text: ".txt", full: ".txt", plain: ".txt" },
  punctuation: { text: " a;b=c, 'd' (1)*!", full: " a;b=c, 'd' (1)*!", plain: " a;b=c, 'd' (1)*!" },
  escape: { text: "100%41", full: "100%41", plain: "100%41" },
  accent: { text: "é", full: "é", plain: "é" },
  japanese: { text: "日本", full: "日本", plain: "__" },
  emoji: { text: "\u{1F600}", full: "\u{1F600}", plain: "_" },
  half: { text: "\uD800", full: "\uFFFD", plain: "_" },
  quote: { text: '"', full: "_", plain: "_" },
  backslash: { text: "\\", full: "_", plain: "_" },
  lineBreak: { text: "\r\n", full: "__", plain: "__" },
  del: { text: "\u007F", full: "_", plain: "_" },
  override: { text: "\u202E", full: "_", plain: "_" },
} as const;

type PieceName = keyof typeof PIECES;

const PIECE_NAMES = [
  "word",
  "extension",
  "punctuation",
  "escape",
  "accent",
  "japanese",
  "emoji",
  "half",
  "quote",
  "backslash",
  "lineBreak",
  "del",
  "override",
] as const satisfies readonly PieceName[];

const BEYOND_LATIN_1: ReadonlySet<PieceName> = new Set(["japanese", "emoji", "half"]);

const UNKNOWN_TYPE = "application/octet-stream";

const TYPES = {
  text: { sent: "text/plain", served: "text/plain" },
  parameter: { sent: "text/plain;\tcharset=utf-8", served: "text/plain;\tcharset=utf-8" },
  accent: { sent: "text/é", served: "text/é" },
  japanese: { sent: "text/日本", served: UNKNOWN_TYPE },
  lineBreak: { sent: "text/plain\r\nx-injected: 1", served: UNKNOWN_TYPE },
  del: { sent: "text/\u007F", served: UNKNOWN_TYPE },
  padded: { sent: "\ttext/plain\r\n", served: "text/plain" },
  noBreakSpace: { sent: "\u00A0text/plain", served: "\u00A0text/plain" },
  blank: { sent: " \t", served: "" },
} as const;

type TypeName = keyof typeof TYPES;

const TYPE_NAMES = [
  "text",
  "parameter",
  "accent",
  "japanese",
  "lineBreak",
  "del",
  "padded",
  "noBreakSpace",
  "blank",
] as const;

type Upload = {
  readonly name: readonly PieceName[];
  readonly type: TypeName;
  readonly bytes: readonly number[];
};

type History = { readonly uploads: readonly Upload[] };

const CONTENTS = [[104, 105], [0, 255, 13, 10], [239, 187, 191]] as const;

const historyArb: Arbitrary<History> = record({
  uploads: array(
    record({
      name: array(constantFrom<PieceName[]>(...PIECE_NAMES), { minLength: 1, maxLength: 5 }),
      type: constantFrom<TypeName[]>("text", "text", "text", ...TYPE_NAMES),
      bytes: constantFrom<(readonly number[])[]>(...CONTENTS),
    }),
    { minLength: 1, maxLength: 3 },
  ),
});

type Download = {
  readonly status: number;
  readonly fullName: string;
  readonly plainName: string;
  readonly namedTwice: boolean;
  readonly type: string;
  readonly injected: boolean;
  readonly bytes: readonly number[];
};

const spell = (name: readonly PieceName[], as: "text" | "full" | "plain"): string =>
  name.map((piece) => PIECES[piece][as]).join("");

const downloadsOf = ({ uploads }: History): Download[] =>
  uploads.map(({ name, type, bytes }) => ({
    status: 200,
    fullName: spell(name, "full"),
    plainName: spell(name, "plain"),
    namedTwice: name.some((piece) => BEYOND_LATIN_1.has(piece)),
    type: TYPES[type].served,
    injected: false,
    bytes,
  }));

const check = (
  _history: History,
  trace: readonly Observation[],
  downloads: readonly Download[],
): Verdict => {
  for (const [index, download] of downloads.entries()) {
    const checkpoint = `download ${index}`;
    const seen = trace.find((observation) => observation.checkpoint === checkpoint);
    const difference = differs(checkpoint, LAW, seen?.value, download);

    if (difference !== undefined) {
      return difference;
    }
  }

  return pass;
};

const STATES: Partial<Record<PieceName, string>> = {
  accent: "name outside ASCII",
  japanese: "name outside Latin-1",
  emoji: "name outside the basic plane",
  half: "name with half of a surrogate pair",
  quote: "name that would end its quotes",
  lineBreak: "name that would end its header",
  del: "name with a DEL",
  override: "name that would be shown backwards",
};

const reached = ({ uploads }: History): Set<string> =>
  new Set(
    uploads.flatMap(({ name, type }) => [
      ...name.flatMap((piece) => STATES[piece] ?? []),
      ...(name.includes("japanese") && name.includes("escape")
        ? ["percent sign in a name that is percent-encoded"]
        : []),
      ...(TYPES[type].served === UNKNOWN_TYPE ? ["type that no header holds"] : []),
      ...(type === "padded" ? ["type in whitespace"] : []),
    ]),
  );

type Parameter = { readonly value: string; readonly quoted: boolean };

/** The parameters of a `Content-Disposition: attachment` header (RFC 6266), or null for anything else. */
const parseDisposition = (header: string): ReadonlyMap<string, Parameter> | null => {
  const parameters = new Map<string, Parameter>();

  const parameter =
    /[\t ]*;[\t ]*(?<key>[\w!#$%&'*+.^`|~-]+)[\t ]*=[\t ]*(?:"(?<quoted>(?:[^"\\]|\\.)*)"|(?<token>[^\s;"]+))/gu;

  const kind = /^attachment/iu.exec(header)?.[0];

  if (kind === undefined || header.slice(kind.length).replaceAll(parameter, "").trim() !== "") {
    return null;
  }

  for (const { groups } of header.matchAll(parameter)) {
    const key = (groups?.key ?? "").toLowerCase();

    if (parameters.has(key)) {
      return null;
    }

    parameters.set(key, {
      value: groups?.quoted?.replaceAll(/\\(.)/gu, "$1") ?? groups?.token ?? "",
      quoted: groups?.quoted !== undefined,
    });
  }

  return parameters;
};

/** An extended value (RFC 8187): only these characters may stand unescaped, and it has no quotes. */
const parseExtended = ({ value, quoted }: Parameter): string => {
  const text = /^UTF-8'[\w-]*'(?<text>(?:[\w!#$&+.^`|~-]|%[0-9A-F]{2})+)$/iu.exec(value)?.groups?.text;

  if (text === undefined || quoted) {
    return `malformed: ${value}`;
  }

  const bytes = (text.match(/%..|[^%]/gu) ?? []).map((unit) =>
    unit.length === 3 ? Number.parseInt(unit.slice(1), 16) : unit.charCodeAt(0),
  );

  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(Uint8Array.from(bytes));
  } catch {
    return `not UTF-8: ${value}`;
  }
};

const readDownload = (
  status: number,
  headers: IncomingHttpHeaders,
  bytes: readonly number[],
): Download => {
  const names = parseDisposition(headers["content-disposition"] ?? "");
  const plainName = names?.get("filename")?.value ?? "none";
  const extended = names?.get("filename*");

  return {
    status,
    fullName: extended === undefined ? plainName : parseExtended(extended),
    plainName,
    namedTwice: extended !== undefined,
    type: headers["content-type"] ?? "none",
    injected: "x-injected" in headers,
    bytes,
  };
};

const download = async (url: string, headers: Record<string, string>): Promise<unknown> =>
  new Promise((resolve) => {
    const request = get(url, { headers, agent: false, timeout: 2_000 }, (response) => {
      const chunks: Buffer[] = [];

      response.on("data", (chunk: Buffer) => chunks.push(chunk));
      response.on("end", () => {
        resolve(
          readDownload(response.statusCode ?? 0, response.headers, [...Buffer.concat(chunks)]),
        );
      });
    });

    request.on("timeout", () => {
      resolve("no answer");
      request.destroy();
    });
    request.on("error", (error) => {
      resolve(`failed: ${error.message}`);
    });
  });

const startWorld = async () => {
  const server = await startServer({
    port: 0,
    logger: () => {},
    config: { ...defaultServerConfig({}), plugins: [], port: 0 },
  });

  const orgId = await server.service.createOrg("Downloads");

  const reader: Principal = {
    actorId: await server.service.createActor(orgId, "human", "reader"),
    orgId,
    scopes: ["channel:create", "artifact:register"],
    provider: "oracle",
  };

  const channel = await server.service.createChannel(reader, "files", "public");

  return { server, reader, channel };
};

let world: ReturnType<typeof startWorld> | undefined;

afterAll(async () => {
  await (await world)?.server.close();
});

const drive = async (
  { uploads }: History,
  observe: (checkpoint: string, value: unknown) => void,
): Promise<void> => {
  world ??= startWorld();

  const { server, reader, channel } = await world;
  const headers = { "x-principal": JSON.stringify(reader), "content-type": "application/json" };
  const ids: string[] = [];

  for (const { name, type, bytes } of uploads) {
    const response = await fetch(`${server.address}/v1/artifacts`, {
      method: "POST",
      headers,
      body: JSON.stringify({
        streamId: channel,
        streamType: "channel",
        filename: spell(name, "text"),
        contentType: TYPES[type].sent,
        contentBase64: Buffer.from(bytes).toString("base64"),
      }),
    });

    const { artifact }: { artifact: { id: string } } = await response.json();

    ids.push(artifact.id);
  }

  for (const [index, id] of ids.entries()) {
    observe(
      `download ${index}`,
      await download(`${server.address}/v1/artifacts/${id}/content`, headers),
    );
  }
};

const upload = (...name: readonly PieceName[]): Upload => ({
  name,
  type: "text",
  bytes: CONTENTS[0],
});

const constructed = [
  {
    name: "a Japanese name with a percent sign",
    enters: ["name outside Latin-1", "percent sign in a name that is percent-encoded"],
    build: (): History => ({ uploads: [upload("japanese", "escape", "extension")] }),
  },
  {
    name: "an accent, an emoji and punctuation in one name",
    enters: ["name outside ASCII", "name outside the basic plane"],
    build: (): History => ({ uploads: [upload("accent", "emoji", "punctuation", "extension")] }),
  },
  {
    name: "a name with half of a surrogate pair",
    enters: ["name with half of a surrogate pair"],
    build: (): History => ({ uploads: [upload("half", "extension")] }),
  },
  {
    name: "a name that would end its quotes and its header",
    enters: ["name that would end its quotes", "name that would end its header"],
    build: (): History => ({ uploads: [upload("word", "quote", "backslash", "lineBreak")] }),
  },
  {
    name: "a name with a DEL",
    enters: ["name with a DEL"],
    build: (): History => ({ uploads: [upload("word", "del", "extension")] }),
  },
  {
    name: "a name that would be shown backwards",
    enters: ["name that would be shown backwards"],
    build: (): History => ({ uploads: [upload("japanese", "override", "extension")] }),
  },
  {
    name: "types that no header holds",
    enters: ["type that no header holds"],
    build: (): History => ({
      uploads: [
        { ...upload("word"), type: "japanese" },
        { ...upload("word"), type: "lineBreak" },
        { ...upload("word"), type: "del" },
      ],
    }),
  },
  {
    name: "a type in whitespace",
    enters: ["type in whitespace"],
    build: (): History => ({
      uploads: [
        { ...upload("word"), type: "padded" },
        { ...upload("word"), type: "noBreakSpace" },
        { ...upload("word"), type: "blank" },
      ],
    }),
  },
];

const isDownload = (value: unknown): value is Download =>
  typeof value === "object" && value !== null && "fullName" in value;

const corrupt =
  (change: Partial<Download> | "no answer") =>
  (trace: readonly Observation[]): Observation[] =>
    trace.map((observation) =>
      isDownload(observation.value)
        ? {
            ...observation,
            value: change === "no answer" ? change : { ...observation.value, ...change },
          }
        : observation,
    );

oracleProperty({
  id: LAW,
  law: {
    statement:
      "A download of an accepted artifact answers with its bytes, its name and, if a header can hold it, its type.",
    authority: "docs/spec/http-api.md (GET /v1/artifacts/:artifactId/content), RFC 6266, RFC 8187",
    limits: "Names and types that fit into the client's header limit. One reader.",
  },
  owns: ["src/http/download-headers.ts"],
  histories: {
    arbitrary: historyArb,
    runs: 60,
    fixedSeeds: [7, 2026],
    states: constructed.flatMap(({ enters }) => enters),
    constructed,
    bases: 1,
  },
  model: downloadsOf,
  reached,
  driver: drive,
  check,
  calibrations: [
    {
      name: "rejects a download without an answer",
      law: LAW,
      history: { constructed: "a name with half of a surrogate pair" },
      corrupt: corrupt("no answer"),
    },
    {
      name: "rejects a name that lost its characters",
      law: LAW,
      history: { constructed: "a Japanese name with a percent sign" },
      corrupt: corrupt({ fullName: "__100%41.txt" }),
    },
    {
      name: "rejects a second name that wasn't needed",
      law: LAW,
      history: { constructed: "a name with a DEL" },
      corrupt: corrupt({ namedTwice: true }),
    },
    {
      name: "rejects a type that added a header",
      law: LAW,
      history: { constructed: "types that no header holds" },
      corrupt: corrupt({ injected: true }),
    },
  ],
});
