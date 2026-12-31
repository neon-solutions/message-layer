import { once } from "node:events";
import { createServer } from "node:http";
import type { RequestListener } from "node:http";
import type { AddressInfo } from "node:net";
import { NodeWS } from "@effect/platform-node";
import {
  Config,
  ConfigProvider,
  Effect,
  Fiber,
  Layer,
  Logger,
  Redacted,
  Ref,
  Schedule,
  Stream,
  Tracer,
} from "effect";
import { FetchHttpClient, HttpClient } from "effect/http";
import { Socket } from "effect/socket";
import { TestClock } from "effect/testing";
import type { Duplex } from "node:stream";
import { inspect } from "node:util";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { WebSocketServer } from "ws";
import type { WebSocket } from "ws";
import { apiKeyAuthPlugin } from "../../src/plugins/api-key-auth.js";
import { searchPlugin } from "../../src/plugins/search.js";
import { webhookPlugin } from "../../src/plugins/webhooks.js";
import { websocketPlugin } from "../../src/plugins/websocket.js";
import { MessageLayerClient, SubscriptionError } from "../../src/sdk/effect.js";
import type { MessageLayerClientOptions } from "../../src/sdk/effect.js";
import { MessageLayerClient as PromiseClient } from "../../src/sdk/index.js";
import { startServer } from "../../src/server-runtime.js";
import type { RunningServer } from "../../src/server-runtime.js";
import type { Principal } from "../../src/types.js";

const API_KEY = "a-key-that-must-not-show-up";

let server: RunningServer;
let alice: Principal;
let bob: Principal;

const clientLayer = (options: Partial<MessageLayerClientOptions> = {}) =>
  Layer.merge(
    MessageLayerClient.layer({
      baseUrl: server.address,
      principal: alice,
      apiKey: Redacted.make(API_KEY),
      ...options,
    }),
    NodeWS.layerWebSocketConstructor,
  ).pipe(Layer.provideMerge(FetchHttpClient.layer));

const text = (value: string) => [{ type: "text", payload: { text: value } }] as const;

const append = (channelId: string, value: string) =>
  MessageLayerClient.pipe(
    Effect.flatMap((client) =>
      client.appendMessage({
        streamId: channelId,
        streamType: "channel",
        parts: [...text(value)],
        idempotencyKey: value,
      }),
    ),
  );

const withStub = async <A>(
  handle: RequestListener,
  use: (baseUrl: string) => Promise<A>,
): Promise<A> => {
  const stub = createServer(handle);
  await new Promise<void>((resolve) => stub.listen(0, "127.0.0.1", resolve));

  try {
    return await use(`http://127.0.0.1:${(stub.address() as AddressInfo).port}`);
  } finally {
    stub.closeAllConnections();
    stub.close();
  }
};

const withSockets = async (
  connected: (ws: WebSocket) => void,
  use: (baseUrl: string, wss: WebSocketServer) => Promise<void>,
): Promise<void> => {
  const wss = new WebSocketServer({ port: 0, host: "127.0.0.1" });
  wss.on("connection", connected);
  await once(wss, "listening");

  try {
    await use(`http://127.0.0.1:${(wss.address() as AddressInfo).port}`, wss);
  } finally {
    wss.close();
  }
};

beforeAll(async () => {
  process.env.SDK_EFFECT_TEST_KEY = API_KEY;
  server = await startServer({
    port: 0,
    config: {
      port: 0,
      storage: { adapter: "pglite", path: "memory://" },
      artifacts: { kind: "memory", maxBytes: 1024 * 1024 },
      plugins: [
        apiKeyAuthPlugin({ envKey: "SDK_EFFECT_TEST_KEY" }),
        searchPlugin(),
        webhookPlugin(),
        websocketPlugin(),
      ],
    },
  });

  const orgId = await server.service.createOrg("effect-sdk");
  const aliceId = await server.service.createActor(orgId, "human", "Alice");
  const bobId = await server.service.createActor(orgId, "agent", "Bob");

  alice = {
    actorId: aliceId,
    orgId,
    scopes: ["channel:create", "channel:admin", "message:append", "grant:create", "webhook:subscribe"],
    provider: "test",
  };
  bob = { actorId: bobId, orgId, scopes: [], provider: "test" };
});

afterAll(async () => {
  await server.close();
  delete process.env.SDK_EFFECT_TEST_KEY;
});

describe("requests of the Effect client", () => {
  test("it has every method of the Promise client", async () => {
    const client = await Effect.runPromise(
      MessageLayerClient.pipe(Effect.provide(clientLayer())),
    );
    const methods = Object.getOwnPropertyNames(PromiseClient.prototype).filter(
      (name) => name !== "constructor" && name !== "run",
    );

    expect(Object.keys(client).toSorted()).toEqual(methods.toSorted());
  });

  test("it creates an org, an actor, a channel and a message, and reads them", async () => {
    const program = Effect.gen(function* () {
      const setup = yield* MessageLayerClient;
      const { orgId } = yield* setup.createOrg("from-effect");
      const { actorId } = yield* setup.createActor({
        orgId,
        displayName: "Carol",
        actorType: "human",
      });

      const carol = yield* MessageLayerClient.make({
        baseUrl: server.address,
        apiKey: Redacted.make(API_KEY),
        principal: {
          actorId,
          orgId,
          scopes: ["channel:create", "message:append"],
          provider: "test",
        },
      });
      const { channelId } = yield* carol.createChannel("general");
      yield* carol.appendMessage({
        streamId: channelId,
        streamType: "channel",
        parts: [...text("hello")],
        idempotencyKey: "1",
      });

      return yield* carol.listMessages(channelId);
    });

    const messages = await Effect.runPromise(
      program.pipe(Effect.provide(clientLayer({ principal: undefined }))),
    );

    expect(messages).toMatchObject([{ streamSeq: 1, parts: [{ payload: { text: "hello" } }] }]);
  });

  test("it reads its options from the config, and says which one is missing", async () => {
    const layer = MessageLayerClient.layerConfig({
      baseUrl: Config.String("MESSAGE_LAYER_URL"),
      apiKey: Config.Redacted("MESSAGE_LAYER_API_KEY"),
      principal: Config.succeed(alice),
    }).pipe(Layer.provide(FetchHttpClient.layer));

    const listed = (env: Record<string, string>) =>
      MessageLayerClient.pipe(
        Effect.flatMap((client) => client.listMembers()),
        Effect.provide(layer),
        Effect.provideService(
          ConfigProvider.ConfigProvider,
          ConfigProvider.fromEnv({ env }),
        ),
      );

    const env = { MESSAGE_LAYER_URL: server.address, MESSAGE_LAYER_API_KEY: API_KEY };
    expect(await Effect.runPromise(listed(env))).toHaveLength(2);

    const error = await Effect.runPromise(
      listed({ MESSAGE_LAYER_URL: server.address }).pipe(Effect.flip),
    );
    expect(error._tag).toBe("ConfigError");
    expect(String(error)).toContain("MESSAGE_LAYER_API_KEY");
  });

  test("a refused request fails with the error of the server", async () => {
    const errors = await Effect.runPromise(
      Effect.gen(function* () {
        const client = yield* MessageLayerClient;
        const asBob = yield* MessageLayerClient.make({
          baseUrl: server.address,
          principal: bob,
          apiKey: Redacted.make(API_KEY),
        });
        const withoutKey = yield* MessageLayerClient.make({
          baseUrl: server.address,
          principal: alice,
        });

        return {
          denied: yield* asBob.createChannel("not-allowed").pipe(Effect.flip),
          missing: yield* client.listMessages("ch_missing").pipe(Effect.flip),
          invalid: yield* client.listCommands("").pipe(
            Effect.andThen(client.createChannel("")),
            Effect.flip,
          ),
          unauthorized: yield* withoutKey.listChannels().pipe(Effect.flip),
          noRequest: yield* client.getPermissionRequest("pr_missing"),
        };
      }).pipe(Effect.provide(clientLayer())),
    );

    expect(errors.denied).toMatchObject({
      _tag: "PermissionDeniedError",
      capability: "channel:create",
    });
    expect(errors.missing).toMatchObject({
      _tag: "ResourceNotFoundError",
      message: "stream not found: ch_missing",
    });
    expect(errors.invalid._tag).toBe("ValidationFailedError");
    expect(errors.unauthorized._tag).toBe("UnauthorizedError");
    expect(errors.noRequest).toBeNull();
  });

  test("a transient failure can be retried, and others keep their response", async () => {
    let requests = 0;

    await withStub(
      (request, response) => {
        requests += 1;

        if (request.url === "/v1/members") {
          response.writeHead(401).end("no");
        } else if (request.url === "/v1/actors") {
          response.writeHead(500, { "content-type": "application/json" });
          response.end(JSON.stringify({ error: "unexpected error", code: "ERROR" }));
        } else if (requests < 3) {
          response.writeHead(503).end("<html>starting</html>");
        } else {
          response.writeHead(200).end(JSON.stringify({ channels: [] }));
        }
      },
      async (baseUrl) => {
        const { channels, unauthorized, unexpected } = await Effect.runPromise(
          Effect.gen(function* () {
            const client = yield* MessageLayerClient;

            return {
              channels: yield* client.listChannels().pipe(
                Effect.retry({ times: 5, while: HttpClient.isTransientError }),
              ),
              unauthorized: yield* client.listMembers().pipe(Effect.flip),
              unexpected: yield* client.listActors().pipe(Effect.flip),
            };
          }).pipe(Effect.provide(clientLayer({ baseUrl }))),
        );

        expect(channels).toEqual([]);
        expect(unauthorized).toMatchObject({ _tag: "UnauthorizedError", message: "unauthorized" });
        expect(unexpected).toMatchObject({
          _tag: "HttpClientError",
          reason: { _tag: "StatusCodeError", description: "unexpected error" },
        });
      },
    );

    expect(requests).toBe(5);
  });

  test("a body that is no JSON and an answer that does not fit are errors", async () => {
    const payload: Record<string, unknown> = {};
    payload.self = payload;

    await withStub(
      (_request, response) => response.end('{"channels":[{"id":"ch_1"}]}'),
      async (baseUrl) => {
        const reasons = await Effect.runPromise(
          Effect.gen(function* () {
            const client = yield* MessageLayerClient;

            const withBrokenKey = yield* MessageLayerClient.make({
              baseUrl,
              apiKey: Redacted.make("broken\nkey"),
            });

            const errors = yield* Effect.all([
              Effect.flip(
                client.editMessage("msg", [
                  { type: "text", payload: payload as { text: string } },
                ]),
              ),
              Effect.flip(client.listChannels()),
              Effect.flip(client.search("private words")),
              Effect.flip(withBrokenKey.listChannels()),
            ]);

            expect(inspect(errors, { depth: 10 })).not.toMatch(/private|broken/u);

            return errors.map((error) =>
              error._tag === "HttpClientError"
                ? [error.reason._tag, "description" in error.reason && error.reason.description]
                : error._tag,
            );
          }).pipe(Effect.provide(clientLayer({ baseUrl }))),
        );

        expect(reasons).toEqual([
          ["EncodeError", false],
          ["DecodeError", expect.stringContaining("unexpected response shape from /v1/channels")],
          ["DecodeError", expect.stringContaining("unexpected response shape from /v1/search:")],
          ["EncodeError", expect.stringContaining("characters that a header cannot contain")],
        ]);
      },
    );
  });

  test("interruption aborts the request", async () => {
    let arrived: () => void = () => undefined;
    let aborted: () => void = () => undefined;
    const arrival = new Promise<void>((resolve) => (arrived = resolve));
    const abort = new Promise<void>((resolve) => (aborted = resolve));

    await withStub(
      (request) => {
        request.socket.on("close", () => aborted());
        arrived();
      },
      async (baseUrl) => {
        const fiber = Effect.runFork(
          MessageLayerClient.pipe(
            Effect.flatMap((client) => client.listChannels()),
            Effect.provide(clientLayer({ baseUrl })),
          ),
        );
        await arrival;
        await Effect.runPromise(Fiber.interrupt(fiber));
        await abort;
      },
    );
  });

  test("it waits for a permission request until somebody answers or the time is up", async () => {
    const program = Effect.gen(function* () {
      const client = yield* MessageLayerClient;
      const asBob = yield* MessageLayerClient.make({
        baseUrl: server.address,
        principal: bob,
        apiKey: Redacted.make(API_KEY),
      });
      const { channelId } = yield* client.createChannel("approvals");
      const { requestId } = yield* asBob.createPermissionRequest({
        action: "message:append",
        resourceType: "channel",
        resourceId: channelId,
      });

      const unanswered = yield* asBob.waitForPermissionResolution(requestId, { timeout: 0 });
      const waiting = yield* asBob
        .waitForPermissionResolution(requestId, { pollInterval: "10 millis" })
        .pipe(Effect.forkChild);
      yield* client.resolvePermissionRequest(requestId, true);

      return {
        unanswered,
        answered: yield* Fiber.join(waiting),
        missing: yield* asBob.waitForPermissionResolution("pr_missing"),
      };
    });

    expect(await Effect.runPromise(program.pipe(Effect.provide(clientLayer())))).toEqual({
      unanswered: "open",
      answered: "approved",
      missing: "denied",
    });
  });

  test("spans have the name of the operation, and no credential or search text", async () => {
    const spans: Tracer.Span[] = [];
    const logged: string[] = [];

    await Effect.runPromise(
      Effect.gen(function* () {
        const client = yield* MessageLayerClient;
        yield* client.search("private words").pipe(Effect.withSpan("app"));
        yield* client.createWebhookSubscription({
          // An address needs no DNS, and no test here changes a privacy policy.
          endpoint: "https://1.1.1.1/hook",
          eventTypes: ["privacy_policy.updated"],
          secret: Redacted.make("webhook-secret"),
        });
        yield* client.listMessages("ch_missing").pipe(
          Effect.tapCause((cause) => Effect.logError("failed", client, cause)),
          Effect.ignore,
        );
      }).pipe(
        Effect.provide(clientLayer()),
        // By default, spans have only a few headers.
        Effect.provideService(HttpClient.TracerHeaderFilter, () => true),
        Effect.withTracer(
          Tracer.make({
            span: (options) => {
              const span = new Tracer.NativeSpan(options);
              spans.push(span);

              return span;
            },
          }),
        ),
        Effect.provide(
          Logger.layer([
            Logger.make((options) => logged.push(inspect(options.message, { depth: 10 }))),
          ]),
        ),
      ),
    );

    expect(spans.map(({ name }) => name)).toEqual(
      expect.arrayContaining(["app", "message_layer.search", "message_layer.list_messages"]),
    );

    const seen = [
      ...logged,
      ...spans.map((span) => inspect([...span.attributes], { depth: 10 })),
    ].join("\n");
    expect(seen).toContain("x-api-key");
    expect(logged).toHaveLength(1);

    for (const secret of [API_KEY, "private", "webhook-secret", alice.actorId]) {
      expect(seen).not.toContain(secret);
    }
  });
});

describe("subscriptions of the Effect client", () => {
  const eventFrame = (streamSeq: number) =>
    JSON.stringify({
      type: "event",
      event: {
        type: "message.appended",
        orgId: "org",
        streamId: "chn",
        payload: {},
        streamSeq,
        createdAt: "now",
      },
    });

  const collect = (channelId: string, options?: { readonly fromSeq: number }) =>
    Stream.unwrap(
      MessageLayerClient.pipe(Effect.map((client) => client.subscribe(channelId, options))),
    );

  test("they replay and follow a stream, past the API key of the server, until it is enough", async () => {
    const program = Effect.gen(function* () {
      const client = yield* MessageLayerClient;
      const { channelId } = yield* client.createChannel("live");
      yield* append(channelId, "one");
      yield* append(channelId, "two");

      return yield* collect(channelId, { fromSeq: 1 }).pipe(
        Stream.tap((event) => (event.streamSeq === 2 ? append(channelId, "three") : Effect.void)),
        Stream.take(2),
        Stream.map((event) => [event.type, event.streamSeq]),
        Stream.runCollect,
      );
    });

    expect(await Effect.runPromise(program.pipe(Effect.provide(clientLayer())))).toEqual([
      ["message.appended", 2],
      ["message.appended", 3],
    ]);
  });

  test("one subscription follows every stream, with what notifies the actor", async () => {
    const program = Effect.gen(function* () {
      const client = yield* MessageLayerClient;
      const { channelId: log } = yield* client.createChannel("log", "public", "none");
      const { channelId: open } = yield* client.createChannel("open");

      const followed = (options?: { readonly notificationLevel: "all" }) =>
        client.subscribeAll(options).pipe(
          Stream.filter(({ type }) => type === "message.appended"),
          Stream.map(({ streamId }) => (streamId === log ? "log" : "open")),
        );

      // Posted again until the subscription has started, since it has no replay.
      const posting = Effect.forEach([log, open], (streamId) =>
        append(streamId, `${streamId} ${counter++}`),
      ).pipe(Effect.delay("50 millis"), Effect.forever);

      const collected = (options?: { readonly notificationLevel: "all" }) =>
        followed(options).pipe(Stream.take(4), Stream.runCollect, Effect.raceFirst(posting));

      const own = yield* collected();
      const all = yield* collected({ notificationLevel: "all" });

      return { own: new Set(own), all: new Set(all) };
    });

    let counter = 0;

    expect(await Effect.runPromise(program.pipe(Effect.provide(clientLayer())))).toEqual({
      own: new Set(["open"]),
      all: new Set(["log", "open"]),
    });
  });

  test("they fail with the reason when access is refused or taken away", async () => {
    const errors = await Effect.runPromise(
      Effect.gen(function* () {
        const client = yield* MessageLayerClient;
        const asBob = yield* MessageLayerClient.make({
          baseUrl: server.address,
          principal: bob,
          apiKey: Redacted.make(API_KEY),
        });
        const { channelId } = yield* client.createChannel("secret", "private");
        yield* append(channelId, "first");
        const failure = <R = never>(streamId: string, onEvent: Effect.Effect<void, never, R> = Effect.void) =>
          asBob.subscribe(streamId).pipe(
            Stream.runForEach(() => onEvent),
            Effect.flip,
          );

        const denied = yield* failure(channelId);
        yield* client.addChannelMember(channelId, bob.actorId);
        const removed = yield* failure(
          channelId,
          client.removeChannelMember(channelId, bob.actorId).pipe(
            Effect.andThen(append(channelId, "after")),
            Effect.orDie,
            Effect.asVoid,
          ),
        );

        return { denied, removed, missing: yield* failure("ch_missing") };
      }).pipe(Effect.provide(clientLayer())),
    );

    expect(errors.denied._tag).toBe("PermissionDeniedError");
    expect(errors.removed._tag).toBe("PermissionDeniedError");
    expect(errors.missing._tag).toBe("ResourceNotFoundError");
  });

  test("a wrong key fails without showing it", async () => {
    const error = await Effect.runPromise(
      collect("ch_any").pipe(
        Stream.runDrain,
        Effect.flip,
        Effect.provide(clientLayer({ apiKey: Redacted.make("wrong-key") })),
      ),
    );

    expect(error).toMatchObject({
      _tag: "SocketError",
      reason: { _tag: "SocketOpenError", status: 401 },
    });
    expect(inspect(error, { depth: 10 })).toContain("Unexpected server response: 401");
    expect(inspect(error, { depth: 10 })).not.toMatch(/wrong-key|principal/u);
  });

  test("a closed connection fails, and a retry continues after the last event", async () => {
    const subscriptions: number[] = [];

    const program = Effect.gen(function* () {
      const client = yield* MessageLayerClient;
      const lastSeq = yield* Ref.make(0);

      return yield* Stream.unwrap(
        Effect.map(Ref.get(lastSeq), (fromSeq) => client.subscribe("ch", { fromSeq })),
      ).pipe(
        Stream.tap((event) => Ref.set(lastSeq, event.streamSeq ?? 0)),
        Stream.retry(Schedule.spaced("10 millis")),
        Stream.take(3),
        Stream.map((event) => event.streamSeq),
        Stream.runCollect,
      );
    });

    await withSockets(
      (ws) => {
        ws.send(JSON.stringify({ type: "welcome", actorId: "a", orgId: "o" }));
        ws.on("message", (raw) => {
          const { fromSeq } = JSON.parse(String(raw)) as { fromSeq: number };
          subscriptions.push(fromSeq);
          ws.send(eventFrame(fromSeq + 1));
          ws.close(1000);
        });
      },
      async (baseUrl) => {
        const layer = MessageLayerClient.layer({ baseUrl }).pipe(
          Layer.provide(FetchHttpClient.layer),
          Layer.merge(Socket.layerWebSocketConstructorGlobal),
        );

        expect(await Effect.runPromise(program.pipe(Effect.provide(layer)))).toEqual([1, 2, 3]);
      },
    );

    expect(subscriptions).toEqual([0, 1, 2]);
  });

  test("a server that does not finish the handshake, or breaks the protocol, fails them", async () => {
    const connected = Promise.withResolvers<void>();
    const silent = createServer();
    silent.on("upgrade", () => connected.resolve());
    await new Promise<void>((resolve) => silent.listen(0, "127.0.0.1", resolve));

    const failure = (baseUrl: string) =>
      collect("ch").pipe(Stream.runDrain, Effect.flip, Effect.provide(clientLayer({ baseUrl })));

    const timedOut = await Effect.runPromise(
      Effect.gen(function* () {
        const fiber = yield* failure(
          `http://127.0.0.1:${(silent.address() as AddressInfo).port}`,
        ).pipe(Effect.forkChild);
        yield* Effect.promise(() => connected.promise);
        yield* TestClock.adjust("1 minute");

        return yield* Fiber.join(fiber);
      }).pipe(Effect.provide(TestClock.layer())),
    );
    silent.closeAllConnections();
    silent.close();

    expect(timedOut).toMatchObject({ reason: { _tag: "SocketOpenError", kind: "Timeout" } });

    await withSockets(
      // A frame of a type that WebSockets don't have.
      (ws) => (ws as unknown as { _socket: Duplex })._socket.write(Buffer.from([0xff, 0xff])),
      async (baseUrl) => {
        const broken = await Effect.runPromise(failure(baseUrl));

        expect(broken).toMatchObject({ _tag: "SocketError", reason: { _tag: "SocketReadError" } });
        expect(inspect(broken, { depth: 10 })).toContain("Invalid WebSocket frame");
        expect(inspect(broken, { depth: 10 })).not.toMatch(/a-key-that|principal/u);
      },
    );
  });

  test("an ended subscription closes its connection", async () => {
    await withSockets(
      (ws) => ws.send(eventFrame(1)),
      async (baseUrl, wss) => {
        const events = await Effect.runPromise(
          collect("ch").pipe(
            Stream.take(1),
            Stream.runCollect,
            Effect.provide(clientLayer({ baseUrl })),
          ),
        );

        expect(events).toHaveLength(1);
        await expect.poll(() => wss.clients.size).toBe(0);
      },
    );
  });

  test.each([
    ["an error without a code", '{"type":"error","error":"internal error"}', "internal error"],
    ["an event without its content", '{"type":"event"}', "The server sent an unexpected frame"],
    ["text that is not JSON", "nope", "The server sent an unexpected frame"],
  ])("%s ends them", async (_name, frame, message) => {
    await withSockets(
      (ws) => ws.send(frame),
      async (baseUrl) => {
        const error = await Effect.runPromise(
          collect("ch").pipe(
            Stream.runDrain,
            Effect.flip,
            Effect.provide(clientLayer({ baseUrl })),
          ),
        );

        expect(error).toBeInstanceOf(SubscriptionError);
        expect(error.message).toBe(message);
      },
    );
  });
});
