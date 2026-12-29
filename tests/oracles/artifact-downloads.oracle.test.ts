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
 * expected name without looking at a header. The SDK lists the stored name. Both Fetch and
 * node:http read the attachment over the wire. Browser save dialogs have their own naming rules.
 */
import { createHash, randomUUID } from "node:crypto";
import type { IncomingHttpHeaders } from "node:http";
import { once } from "node:events";
import { get, IncomingMessage } from "node:http";
import { buffer } from "node:stream/consumers";
import type { Observation, Verdict } from "@tanstack/oracles";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Arbitrary } from "fast-check";
import { array, constantFrom, record } from "fast-check";
import { Predicate } from "effect";
import { aroundAll } from "vitest";
import { defaultServerConfig } from "../../src/config.js";
import { MessageLayerClient } from "../../src/sdk/index.js";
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
  c1: { text: "\u0080\u0085\u009F", full: "___", plain: "___" },
  isolate: { text: "\u2066a\u2067b\u2068c\u2069", full: "_a_b_c_", plain: "_a_b_c_" },
  bom: { text: "\uFEFF", full: "\uFEFF", plain: "_" },
  combining: { text: "e\u0301", full: "e\u0301", plain: "e_" },
  boundary: { text: "ÿĀ", full: "ÿĀ", plain: "ÿ_" },
  literal: { text: "%2F+%20%25", full: "%2F+%20%25", plain: "%2F+%20%25" },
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
  "c1",
  "isolate",
  "bom",
  "combining",
  "boundary",
  "literal",
] as const satisfies readonly PieceName[];

const BEYOND_LATIN_1: ReadonlySet<PieceName> = new Set([
  "japanese", "emoji", "half", "bom", "combining", "boundary",
]);

const UNKNOWN_TYPE = "application/octet-stream";

const TYPES = {
  text: { sent: "text/plain", served: "text/plain" },
  parameter: { sent: "text/plain;\tcharset=utf-8", served: "text/plain;\tcharset=utf-8" },
  accent: { sent: "text/é", served: "text/é" },
  bom: { sent: "\uFEFFtext/plain", served: UNKNOWN_TYPE },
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
  "bom",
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
  readonly idMatches: boolean;
  readonly length: string;
  readonly sha256: string;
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
    idMatches: true,
    length: String(bytes.length),
    sha256: createHash("sha256").update(Uint8Array.from(bytes)).digest("hex"),
    bytes,
  }));

const check = (
  { uploads }: History,
  trace: readonly Observation[],
  downloads: readonly Download[],
): Verdict => {
  for (const [index, download] of downloads.entries()) {
    const { name, type } = uploads[index];

    const metadata = {
      filename: spell(name, "text").replaceAll(PIECES.half.text, PIECES.half.full),
      contentType: TYPES[type].sent,
      size: download.bytes.length,
      sha256: download.sha256,
    };

    for (const client of ["metadata", "node", "fetch"]) {
      const checkpoint = `${client} ${index}`;
      const seen = trace.find((observation) => observation.checkpoint === checkpoint);
      const expected = client === "metadata" ? metadata : download;
      const difference = differs(checkpoint, LAW, seen?.value, expected);

      if (difference !== undefined) {
        return difference;
      }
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
  isolate: "only direction controls outside Latin-1",
  c1: "C1 controls",
  combining: "decomposed accent",
  boundary: "Latin-1 boundary",
  literal: "literal percent escapes",
};

const reached = ({ uploads }: History): Set<string> => {
  const states = new Set<string>();

  for (const { name, type } of uploads) {
    for (const piece of name) {
      const state = STATES[piece];

      if (state !== undefined) {
        states.add(state);
      }
    }

    if (name[0] === "bom") {
      states.add("leading byte order mark");
    }

    if (name.includes("japanese") && name.includes("escape")) {
      states.add("percent sign in a name that is percent-encoded");
    }

    if (TYPES[type].served === UNKNOWN_TYPE) {
      states.add("type that no header holds");
    }

    if (type === "padded") {
      states.add("type in whitespace");
    }
  }

  return states;
};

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
      value: groups?.quoted?.replaceAll(/\\(?<char>.)/gu, "$<char>") ?? groups?.token ?? "",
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
    unit.length === 3 ? Number.parseInt(unit.slice(1), 16) : (unit.codePointAt(0) ?? 0),
  );

  try {
    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(Uint8Array.from(bytes));
  } catch {
    return `not UTF-8: ${value}`;
  }
};

const readDownload = (
  id: string,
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
    idMatches: headers["x-artifact-id"] === id,
    length: headers["content-length"] ?? "missing",
    sha256: String(headers["x-artifact-sha256"]),
    bytes,
  };
};

const download = async (id: string, url: string, headers: Record<string, string>) => {
  const request = get(url, { headers, agent: false, signal: AbortSignal.timeout(2000) });
  const args: readonly unknown[] = await once(request, "response");
  const [response] = args;

  if (!(response instanceof IncomingMessage)) {
    throw new TypeError("Expected an HTTP response");
  }

  const bytes = await buffer(response);

  return readDownload(id, response.statusCode ?? 0, response.headers, [...bytes]);
};

const startWorld = async () => {
  const server = await startServer({
    port: 0,
    logger: () => undefined,
    config: { ...defaultServerConfig({ ARTIFACTS_STORAGE: "memory" }), plugins: [], port: 0 },
  });

  const orgId = await server.service.createOrg("Downloads");

  const reader: Principal = {
    actorId: await server.service.createActor(orgId, "human", "reader"),
    orgId,
    scopes: ["channel:create", "artifact:register"],
    provider: "oracle",
  };

  const sdk = new MessageLayerClient({ baseUrl: server.address, principal: reader });

  return { server, reader, sdk };
};

let world: ReturnType<typeof startWorld> | undefined = undefined;

aroundAll(async (runSuite) => {
  try {
    await runSuite();
  } finally {
    const current = await world;
    await current?.server.close();
  }
});

const drive = async (
  { uploads }: History,
  observe: (checkpoint: string, value: Observation["value"]) => void,
): Promise<void> => {
  world ??= startWorld();

  const { server, reader, sdk } = await world;
  const headers = { "x-principal": JSON.stringify(reader) };
  const { channelId } = await sdk.createChannel(`files-${randomUUID()}`);
  const ids: string[] = [];

  for (const { name, type, bytes } of uploads) {
    const artifact = await sdk.registerArtifact({
      streamId: channelId,
      streamType: "channel",
      filename: spell(name, "text"),
      contentType: TYPES[type].sent,
      content: Uint8Array.from(bytes),
    });

    ids.push(artifact.id);
  }

  const listed = await sdk.listStreamArtifacts(channelId);

  for (const [index, id] of ids.entries()) {
    const stored = listed.find((item) => item.id === id);
    observe(`metadata ${index}`, {
      filename: stored?.filename,
      contentType: stored?.contentType,
      size: stored?.size,
      sha256: stored?.sha256,
    });

    const url = `${server.address}/v1/artifacts/${id}/content`;
    observe(`node ${index}`, await download(id, url, headers));

    const response = await fetch(url, { headers });
    const bytes = new Uint8Array(await response.arrayBuffer());
    observe(
      `fetch ${index}`,
      readDownload(id, response.status, Object.fromEntries(response.headers), [...bytes]),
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
    name: "repeated multilingual filenames retain each upload's bytes",
    enters: ["name outside Latin-1", "name outside the basic plane"],
    build: (): History => ({
      uploads: CONTENTS.map((bytes) => ({
        name: ["japanese", "emoji", "extension"],
        type: "text",
        bytes,
      })),
    }),
  },
  {
    name: "a leading byte order mark belongs to the filename",
    enters: ["leading byte order mark"],
    build: (): History => ({
      uploads: [upload("bom", "word", "extension"), { ...upload("word"), type: "bom" }],
    }),
  },
  {
    name: "two names with the same fallback and different content",
    enters: ["decomposed accent", "Latin-1 boundary", "literal percent escapes"],
    build: (): History => ({
      uploads: [
        upload("combining", "japanese", "literal"),
        { ...upload("combining", "emoji", "emoji", "literal"), bytes: CONTENTS[1] },
        upload("boundary", "extension"),
      ],
    }),
  },
  {
    name: "direction isolates collapse to ASCII before choosing the header form",
    enters: ["only direction controls outside Latin-1"],
    build: (): History => ({ uploads: [upload("isolate", "extension")] }),
  },
  {
    name: "Latin-1 control characters in both filename forms",
    enters: ["C1 controls"],
    build: (): History => ({ uploads: [upload("word", "c1"), upload("c1", "japanese")] }),
  },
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
  Predicate.hasProperty(value, "fullName");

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
  owns: ["src/http/download-headers.ts", "src/core/utils.ts#sanitizeDispositionFilename"],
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
      name: "rejects a fallback used in place of the full filename",
      law: LAW,
      history: { constructed: "two names with the same fallback and different content" },
      corrupt: corrupt({ fullName: "e___%2F+%20%25" }),
    },
    {
      name: "rejects the digest of another artifact",
      law: LAW,
      history: { constructed: "two names with the same fallback and different content" },
      corrupt: corrupt({ sha256: "0".repeat(64) }),
    },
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
