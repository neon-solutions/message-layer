import type { IncomingMessage, Server as HttpServer } from "node:http";
import type { Socket } from "node:net";
import { Predicate, Result, Schema } from "effect";
import { WebSocketServer } from "ws";
import type { RawData, WebSocket } from "ws";
import { NonNegativeIntSchema, formatSchemaError } from "./core/schemas.js";
import type { EventBus } from "./event-bus.js";
import { isWebSocketEventDeliverable } from "./event-support.js";
import { parsePrincipalHeader } from "./http/helpers.js";
import type { MessageLayerService } from "./service.js";
import { NotFoundError, PermissionError, StreamTypeSchema } from "./types.js";
import type { DomainEvent, Principal, StreamType } from "./types.js";

export type WebSocketServerHandle = {
  readonly wss: WebSocketServer;
  readonly close: () => Promise<void>;
};

const SubscribeMessageSchema = Schema.Struct({
  type: Schema.Literal("subscribe"),
  streamId: Schema.NonEmptyString,
  streamType: Schema.optional(StreamTypeSchema),
  fromSeq: Schema.optional(NonNegativeIntSchema),
});

const UnsubscribeMessageSchema = Schema.Struct({
  type: Schema.Literal("unsubscribe"),
  streamId: Schema.NonEmptyString,
});

const PingMessageSchema = Schema.Struct({
  type: Schema.Literal("ping"),
});

const ClientMessageSchema = Schema.Union([
  SubscribeMessageSchema,
  UnsubscribeMessageSchema,
  PingMessageSchema,
]);

type SubscribeMessage = typeof SubscribeMessageSchema.Type;

type Subscription = {
  /** Resolves when the replay is sent, or when there is none. */
  readonly started: Promise<void>;
  readonly stop: () => void;
};

type WsServerFrame =
  | { readonly type: "welcome"; readonly actorId: string; readonly orgId: string }
  | { readonly type: "pong" }
  | { readonly type: "subscribed"; readonly streamId: string; readonly lastSeq: number }
  | { readonly type: "unsubscribed"; readonly streamId: string }
  | { readonly type: "event"; readonly event: DomainEvent }
  | {
      readonly type: "error";
      readonly error: string;
      readonly code?: string;
      readonly streamId?: string;
    };

type SendFrame = (frame: WsServerFrame) => void;

type ConnectionContext = {
  readonly principal: Principal;
  readonly service: MessageLayerService;
  readonly bus: EventBus;
  readonly subscriptions: Map<string, Subscription>;
  readonly turns: Map<string, Promise<void>>;
  readonly send: SendFrame;
  readonly isOpen: () => boolean;
  readonly logger: (message: string) => void;
};

export const rawDataToString = (raw: RawData): string => {
  if (Predicate.isString(raw)) {
    return raw;
  }

  if (Buffer.isBuffer(raw)) {
    return raw.toString("utf8");
  }

  if (Array.isArray(raw)) {
    return Buffer.concat(raw).toString("utf8");
  }

  return Buffer.from(raw).toString("utf8");
};

export const extractPrincipal = (req: IncomingMessage, url: URL): Principal | null => {
  const headerValue = req.headers["x-principal"];
  const headerStr = Array.isArray(headerValue) ? headerValue[0] : headerValue;
  const fromHeader = parsePrincipalHeader(headerStr);

  if (fromHeader !== null) {
    return fromHeader;
  }

  const queryValue = url.searchParams.get("principal") ?? undefined;

  return parsePrincipalHeader(queryValue);
};

const inferStreamType = async (
  service: MessageLayerService,
  streamId: string,
): Promise<StreamType> => {
  const dbResult = await service.db.query("SELECT id FROM channels WHERE id=?", [streamId]);

  return dbResult.rows.length > 0 ? "channel" : "thread";
};

/** What tells the events of one message apart. It can have several mentions, one for each part. */
const kindOf = ({ type, payload }: DomainEvent): string =>
  `${type} ${JSON.stringify(payload.partIndex)}`;

/** Where a replay ended. Its limit can cut between the events of one message, which share a `seq`. */
type ReplayEnd = { readonly seq: number; readonly kinds: readonly string[] };

const endOf = (replay: readonly DomainEvent[], fromSeq: number): ReplayEnd => {
  const seq = replay.at(-1)?.streamSeq ?? fromSeq;

  return {
    seq,
    kinds: replay.flatMap((event) => (event.streamSeq === seq ? [kindOf(event)] : [])),
  };
};

/** Whether the client has the event already. */
const isReplayed = (event: DomainEvent, { seq, kinds }: ReplayEnd): boolean =>
  event.streamSeq !== null &&
  (event.streamSeq < seq ||
    (event.streamSeq === seq && (kinds.length === 0 || kinds.includes(kindOf(event)))));

/** Why the principal may not read the stream anymore, or null when it may. */
const findDenial = async (
  ctx: ConnectionContext,
  streamId: string,
  streamType: StreamType,
): Promise<string | null> => {
  try {
    await ctx.service.assertCanReadStream(ctx.principal, streamId, streamType);

    return null;
  } catch (error) {
    return error instanceof PermissionError ? error.message : "subscription revoked";
  }
};

/**
 * Replays the stream, then forwards its live events in the order they were published.
 *
 * It listens before it reads the replay, since an event published while the replay is on its way
 * would be in neither. Every live event has its access check at once, so that it answers for the
 * moment of the event, and then waits for the replay and the events before it.
 */
const openSubscription = (ctx: ConnectionContext, msg: SubscribeMessage): Subscription => {
  const { streamId, fromSeq = 0 } = msg;
  const live = { streamType: msg.streamType ?? "channel", active: true };
  let replayEnd: ReplayEnd = { seq: fromSeq, kinds: [] };
  let stopListening: (() => void) | null = null;

  /** Once, since the bus is the caller's and may count its listeners. */
  const detach = (): void => {
    stopListening?.();
    stopListening = null;
  };

  const stop = (): void => {
    live.active = false;
    detach();
    ctx.subscriptions.delete(streamId);
  };

  /** A denial ends the subscription, so nothing after it is worth keeping while it waits its turn. */
  const check = async (): Promise<string | null> => {
    const denial = await findDenial(ctx, streamId, live.streamType);

    if (denial !== null) {
      detach();
    }

    return denial;
  };

  const forward = async (event: DomainEvent, checked: Promise<string | null>): Promise<void> => {
    const denial = await checked;

    if (!live.active) {
      return;
    }

    if (denial !== null) {
      stop();
      ctx.send({ type: "error", error: denial, code: "PERMISSION_DENIED", streamId });
      ctx.send({ type: "unsubscribed", streamId });
    } else if (!isReplayed(event, replayEnd)) {
      ctx.send({ type: "event", event });
    }
  };

  const listen = (): (() => void) =>
    ctx.bus.subscribe(
      (event) => {
        if (isWebSocketEventDeliverable(event)) {
          const checked = check();

          queue = queue.then(async () => forward(event, checked));
        }
      },
      { orgId: ctx.principal.orgId, streamId },
    );

  const start = async (): Promise<void> => {
    try {
      live.streamType = msg.streamType ?? (await inferStreamType(ctx.service, streamId));
      await ctx.service.assertCanReadStream(ctx.principal, streamId, live.streamType);

      if (!live.active) {
        return;
      }

      stopListening = listen();

      const events = await ctx.service.subscribe(ctx.principal, streamId, {
        streamType: live.streamType,
        fromSeq,
      });

      if (!live.active) {
        return;
      }

      const replay = events.filter((event) => isWebSocketEventDeliverable(event));

      replayEnd = endOf(replay, fromSeq);

      for (const event of replay) {
        ctx.send({ type: "event", event });
      }

      ctx.send({ type: "subscribed", streamId, lastSeq: replayEnd.seq });
    } catch (error) {
      stop();

      if (error instanceof PermissionError) {
        ctx.send({ type: "error", error: error.message, code: "PERMISSION_DENIED" });
      } else if (error instanceof NotFoundError) {
        ctx.send({ type: "error", error: error.message, code: "NOT_FOUND" });
      } else {
        ctx.logger(`[ws] subscribe failed: ${String(error)}`);
        ctx.send({ type: "error", error: "internal error" });
      }
    }
  };

  const started = start();
  let queue = started;

  return { started, stop };
};

const handleSubscribe = async (ctx: ConnectionContext, msg: SubscribeMessage): Promise<void> => {
  if (ctx.subscriptions.has(msg.streamId)) {
    ctx.send({ type: "error", error: "already subscribed", streamId: msg.streamId });

    return;
  }

  if (ctx.isOpen()) {
    const subscription = openSubscription(ctx, msg);

    ctx.subscriptions.set(msg.streamId, subscription);
    await subscription.started;
  }
};

/** A client can send its next frame about a stream before the last one has been handled. */
const inTurn = (ctx: ConnectionContext, streamId: string, handle: () => Promise<void> | void): void => {
  const previous = ctx.turns.get(streamId);

  const takeTurn = async (): Promise<void> => {
    await previous;
    await handle();

    if (ctx.turns.get(streamId) === turn) {
      ctx.turns.delete(streamId);
    }
  };

  const turn = takeTurn();

  ctx.turns.set(streamId, turn);
};

const parseClientFrame = (
  raw: RawData,
):
  | { readonly ok: true; readonly msg: typeof ClientMessageSchema.Type }
  | { readonly ok: false; readonly error: string } => {
  let parsed: unknown = undefined;

  try {
    parsed = JSON.parse(rawDataToString(raw));
  } catch {
    return { ok: false, error: "invalid json" };
  }

  const decoded = Schema.decodeUnknownResult(ClientMessageSchema)(parsed);

  if (Result.isFailure(decoded)) {
    return { ok: false, error: `invalid frame: ${formatSchemaError(decoded.failure)}` };
  }

  return { ok: true, msg: decoded.success };
};

const handleIncomingMessage = (ctx: ConnectionContext, raw: RawData): void => {
  const frame = parseClientFrame(raw);

  if (!frame.ok) {
    ctx.send({ type: "error", error: frame.error });

    return;
  }

  const { msg } = frame;

  if (msg.type === "ping") {
    ctx.send({ type: "pong" });

    return;
  }

  if (msg.type === "unsubscribe") {
    inTurn(ctx, msg.streamId, () => {
      ctx.subscriptions.get(msg.streamId)?.stop();
      ctx.send({ type: "unsubscribed", streamId: msg.streamId });
    });

    return;
  }

  inTurn(ctx, msg.streamId, async () => handleSubscribe(ctx, msg));
};

export const sendFrameSafe = (
  ws: Pick<WebSocket, "readyState" | "OPEN" | "send" | "close">,
  frame: WsServerFrame,
  cleanup: () => void,
): void => {
  if (ws.readyState !== ws.OPEN) {
    return;
  }

  try {
    ws.send(JSON.stringify(frame));
  } catch {
    cleanup();
    ws.close();
  }
};

type ConnectionParams = {
  readonly ws: WebSocket;
  readonly principal: Principal;
  readonly service: MessageLayerService;
  readonly bus: EventBus;
  readonly logger: (message: string) => void;
};

const handleConnection = (params: ConnectionParams): void => {
  const { ws, principal, service, bus, logger } = params;
  const subscriptions = new Map<string, Subscription>();

  const cleanup = () => {
    for (const sub of subscriptions.values()) {
      sub.stop();
    }
  };

  const send: SendFrame = (frame) => {
    sendFrameSafe(ws, frame, cleanup);
  };

  const ctx: ConnectionContext = {
    principal,
    service,
    bus,
    subscriptions,
    turns: new Map(),
    send,
    isOpen: () => ws.readyState === ws.OPEN,
    logger,
  };

  ws.on("message", (raw) => {
    handleIncomingMessage(ctx, raw);
  });

  ws.on("close", cleanup);
  ws.on("error", cleanup);

  send({ type: "welcome", actorId: principal.actorId, orgId: principal.orgId });
};

export const attachWebSocketServer = (
  httpServer: HttpServer,
  service: MessageLayerService,
  bus: EventBus,
  options: { readonly path?: string; readonly logger?: (message: string) => void } = {},
): WebSocketServerHandle => {
  const path = options.path ?? "/v1/ws";
  const logger = options.logger ?? console.error;
  const wss = new WebSocketServer({ noServer: true });

  const onUpgrade = (req: IncomingMessage, socket: Socket, head: Buffer) => {
    const url = new URL(req.url ?? "/", "http://localhost");

    if (url.pathname !== path) {
      return;
    }

    const principal = extractPrincipal(req, url);

    if (principal === null) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();

      return;
    }

    wss.handleUpgrade(req, socket, head, (ws) => {
      handleConnection({ ws, principal, service, bus, logger });
    });
  };

  httpServer.on("upgrade", onUpgrade);

  return {
    wss,
    close: async () => {
      httpServer.off("upgrade", onUpgrade);

      for (const client of wss.clients) {
        client.close(1000, "server closing");
      }

      const { promise, resolve } = Promise.withResolvers<undefined>();

      wss.close(() => {
        resolve(undefined);
      });
      await promise;
    },
  };
};
