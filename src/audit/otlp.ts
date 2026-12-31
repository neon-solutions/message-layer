import { Option, Schema } from "effect";
import { stableJson } from "../core/utils.js";
import type { AuditEvent, AuditRejection, AuditSink } from "./sinks.js";

export type OtlpOptions = {
  /** The complete address for logs, such as `https://collector.example.com/v1/logs`. */
  readonly url: string;
  /** Such as `{ authorization: "Bearer …" }`. */
  readonly headers?: Readonly<Record<string, string>> | undefined;
  /** Default `otlp`. Two endpoints need two names. */
  readonly name?: string | undefined;
};

const text = (key: string, value: string) => ({ key, value: { stringValue: value } });

const toLogRecord = (event: AuditEvent) => {
  // JSON has no exact numbers of this size, so OTLP writes them as text.
  const time = `${Date.parse(event.createdAt)}000000`;

  return {
    timeUnixNano: time,
    observedTimeUnixNano: time,
    severityNumber: 9,
    severityText: "INFO",
    eventName: event.eventType,
    body: { stringValue: event.eventType },
    attributes: [
      text("audit.organization.id", event.orgId),
      { key: "audit.seq", value: { intValue: String(event.seq) } },
      text("audit.id", event.id),
      text("audit.action", event.eventType),
      // The same text that the hash covers.
      text("audit.detail", stableJson(event.payload)),
      text("audit.hash", event.eventHash),
      text("audit.previous_hash", event.prevHash ?? ""),
    ],
  };
};

const toRequest = (events: readonly AuditEvent[]) => ({
  resourceLogs: [
    {
      resource: { attributes: [text("service.name", "message-layer")] },
      scopeLogs: [
        {
          scope: { name: "message-layer/audit" },
          logRecords: events.map((event) => toLogRecord(event)),
        },
      ],
    },
  ],
});

const PartialSuccessSchema = Schema.fromJsonString(
  Schema.Struct({
    partialSuccess: Schema.Struct({
      // OTLP writes this number as text, and some endpoints don't.
      rejectedLogRecords: Schema.Union([Schema.Finite, Schema.FiniteFromString]),
      errorMessage: Schema.optional(Schema.String),
    }),
  }),
);

const decodePartialSuccess = Schema.decodeUnknownOption(PartialSuccessSchema);

/** JSON can write a character of a credential as `\/` or `\u002B`. */
const withoutJsonEscapes = (json: string): string =>
  json.replaceAll(/\\(?:u[\da-f]{4}|["\\/])/giu, (escape) =>
    escape.length > 2 ? String.fromCodePoint(Number.parseInt(escape.slice(2), 16)) : escape.slice(1),
  );

/** Removes the credentials from an answer that repeats them. */
const withoutCredentials = (answer: string, headers: Readonly<Record<string, string>>): string => {
  const secrets = Object.values(headers)
    // The endpoint can repeat the token without the word `Bearer`.
    .flatMap((value) => value.split(/\s+/u))
    // In plain text, a credential loses its own backslashes together with the escapes.
    .flatMap((part) => [part, withoutJsonEscapes(part)])
    .filter((part) => part.length > 0)
    // One can be a part of another.
    .toSorted((a, b) => b.length - a.length);

  const mask = (json: string): string =>
    secrets.reduce((shown, secret) => shown.replaceAll(secret, "***"), withoutJsonEscapes(json));

  // Twice, because a gateway can put the JSON of another server into its own.
  return mask(mask(answer));
};

/**
 * An endpoint can take a request and still refuse some of its entries. It answers with an empty body
 * or with another text when it took all of them.
 */
const partialRejection = (
  answer: string,
  credentials: Readonly<Record<string, string>>,
): AuditRejection | undefined => {
  const { partialSuccess } = decodePartialSuccess(answer).pipe(
    Option.getOrElse(() => ({
      partialSuccess: { rejectedLogRecords: 0, errorMessage: undefined },
    })),
  );

  if (partialSuccess.rejectedLogRecords <= 0) {
    return undefined;
  }

  return {
    rejected: partialSuccess.rejectedLogRecords,
    reason: withoutCredentials(
      partialSuccess.errorMessage ?? "The endpoint gave no reason",
      credentials,
    ).slice(0, 500),
  };
};

const checkedUrl = (url: string): string => {
  const parsed = URL.canParse(url) ? new URL(url) : undefined;

  if (parsed === undefined || !/^https?:$/u.test(parsed.protocol)) {
    throw new Error("The url of otlp() has to be an http(s) address");
  }

  if (parsed.username.length > 0 || parsed.password.length > 0) {
    throw new Error("The url of otlp() must not have a password. Use headers.");
  }

  return parsed.href;
};

const checkedHeaders = (headers: Readonly<Record<string, string>>): Headers => {
  for (const [name, value] of Object.entries(headers)) {
    try {
      new Headers().set(name, value);
    } catch {
      // The original error repeats the value, which is a credential.
      throw new Error(`otlp() cannot send the header ${JSON.stringify(name)}`);
    }
  }

  const checked = new Headers({ ...headers });

  checked.set("content-type", "application/json");

  return checked;
};

/** Sends the audit log to an OpenTelemetry endpoint, with OTLP as JSON over HTTP. */
export const otlp = (options: OtlpOptions): AuditSink => {
  const url = checkedUrl(options.url);
  const credentials = { ...options.headers };
  const headers = checkedHeaders(credentials);

  const send = async (
    events: readonly AuditEvent[],
    signal: AbortSignal,
  ): Promise<AuditRejection | undefined> => {
    const response = await fetch(url, {
      method: "POST",
      headers,
      body: JSON.stringify(toRequest(events)),
      // A redirect would send the credentials to another address.
      redirect: "error",
      signal: AbortSignal.any([signal, AbortSignal.timeout(10_000)]),
    });

    const answer = await response.text();
    // A page for people means that the address is wrong, whatever its status says.
    const isPage = /text\/html/iu.test(response.headers.get("content-type") ?? "");

    // Loki answers 260 when it takes no entries at all.
    const isTaken = response.ok && response.status !== 260 && !isPage;

    if (isTaken) {
      return partialRejection(answer, credentials);
    }

    const reason = `The OTLP endpoint answered ${response.status}: ${withoutCredentials(answer, credentials).slice(0, 500)}`;
    // Another attempt with the same content gets the same answer. Proxies send a 413 as a page.
    const isRefused = response.status === 413 || (response.status === 400 && !isPage);

    // A rate limit can be lower than the size of the batch.
    if (response.status === 429 && events.length > 1) {
      throw new DOMException(reason, "TimeoutError");
    }

    if (!isRefused) {
      throw new Error(reason);
    }

    return events.length === 1 ? { rejected: 1, reason } : sendHalves(events, signal);
  };

  /** One entry that the endpoint refuses must not take the others with it. */
  const sendHalves = async (
    events: readonly AuditEvent[],
    signal: AbortSignal,
  ): Promise<AuditRejection | undefined> => {
    const middle = Math.ceil(events.length / 2);
    // One after the other, so that the endpoint gets the entries in the order of the log.
    const first = await send(events.slice(0, middle), signal);

    try {
      const second = await send(events.slice(middle), signal);

      return first === undefined || second === undefined
        ? (first ?? second)
        : { rejected: first.rejected + second.rejected, reason: first.reason };
    } catch (error) {
      // The next attempt starts with the first half again, and only fewer entries get it further.
      throw new DOMException(String(error), "TimeoutError");
    }
  };

  return {
    name: options.name ?? "otlp",
    write: async (events, { signal }) => send(events, signal),
  };
};
