import { Option, Predicate, Schema } from "effect";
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

/**
 * An endpoint can take a request and still refuse some of its entries. It answers with an empty body
 * or with another text when it took all of them.
 */
const partialRejection = (answer: string): AuditRejection | undefined => {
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
    reason: (partialSuccess.errorMessage ?? "The endpoint gave no reason").slice(0, 500),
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

/** Removes the credentials from an answer that repeats them. */
const withoutCredentials = (answer: string, headers: Readonly<Record<string, string>>): string => {
  // The endpoint can repeat the token without the word `Bearer`.
  const secrets = Object.values(headers)
    .flatMap((value) => value.split(/\s+/u))
    .filter((part) => part.length >= 6);

  return secrets.reduce((shown, secret) => shown.replaceAll(secret, "***"), answer);
};

/** Sends the audit log to an OpenTelemetry endpoint, with OTLP as JSON over HTTP. */
export const otlp = (options: OtlpOptions): AuditSink => {
  const url = checkedUrl(options.url);
  const credentials = options.headers ?? {};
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

    const answer = withoutCredentials(await response.text(), credentials);
    // A page for people means that the address is wrong, whatever its status says.
    const isPage = response.headers.get("content-type")?.includes("text/html") === true;

    if (response.ok && !isPage) {
      return partialRejection(answer);
    }

    const reason = `The OTLP endpoint answered ${response.status}: ${answer.slice(0, 500)}`;

    // Another attempt with the same content gets the same answer.
    if (response.status !== 400 && response.status !== 413) {
      throw new Error(reason);
    }

    return events.length === 1 ? { rejected: 1, reason } : sendEach(events, signal);
  };

  /** One entry that the endpoint refuses must not take the others with it. */
  const sendEach = async (
    events: readonly AuditEvent[],
    signal: AbortSignal,
  ): Promise<AuditRejection | undefined> => {
    const answers = await Promise.all(
      events.slice(0, 10).map(async (event) => send([event], signal)),
    );

    const rest = events.length > 10 ? await sendEach(events.slice(10), signal) : undefined;
    const rejections = [...answers, rest].filter((answer) => Predicate.isNotUndefined(answer));
    const [first] = rejections;

    return first === undefined
      ? undefined
      : {
          rejected: rejections.reduce((sum, { rejected }) => sum + rejected, 0),
          reason: first.reason,
        };
  };

  return {
    name: options.name ?? "otlp",
    write: async (events, { signal }) => send(events, signal),
  };
};
