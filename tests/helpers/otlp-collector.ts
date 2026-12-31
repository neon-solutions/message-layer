import { createServer } from "node:http";
import type { IncomingHttpHeaders } from "node:http";

export type LogRecord = {
  readonly timeUnixNano: string;
  readonly eventName: string;
  readonly attributes: readonly {
    readonly key: string;
    readonly value: { readonly stringValue?: string; readonly intValue?: string };
  }[];
};

export type Answer = {
  readonly status?: number;
  readonly headers?: Readonly<Record<string, string>>;
  readonly body?: string;
};

export const attributesOf = (record: LogRecord): Record<string, string | undefined> =>
  Object.fromEntries(
    record.attributes.map(({ key, value }) => [key, value.stringValue ?? value.intValue]),
  );

/** An OTLP endpoint that takes everything, or answers what the test wants. */
export const startCollector = async (
  respond: (
    records: readonly LogRecord[],
    headers: IncomingHttpHeaders,
  ) => Answer | undefined | Promise<Answer | undefined> = () => undefined,
) => {
  const taken: LogRecord[] = [];
  const requests: { readonly headers: IncomingHttpHeaders; readonly records: number }[] = [];

  const server = createServer(async (request, response) => {
    const chunks: Buffer[] = [];

    for await (const chunk of request) {
      chunks.push(chunk);
    }

    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    const records: readonly LogRecord[] = body.resourceLogs[0].scopeLogs[0].logRecords;
    const answer = await respond(records, request.headers);

    requests.push({ headers: request.headers, records: records.length });

    if (answer === undefined) {
      taken.push(...records);
    }

    response.writeHead(answer?.status ?? 200, {
      ...(answer?.status === 204 ? {} : { "content-type": "application/json" }),
      ...answer?.headers,
    });
    response.end(answer === undefined ? "{}" : answer.body);
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));

  const address = server.address();

  if (address === null || typeof address === "string") {
    throw new Error("The collector has no port");
  }

  return {
    url: `http://127.0.0.1:${address.port}/v1/logs`,
    taken,
    requests,
    close: async () => {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    },
  };
};
