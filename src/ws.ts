import type { IncomingMessage, Server as HttpServer } from "node:http";
import type { Socket } from "node:net";
import { WebSocketServer } from "ws";
import type { RawData, WebSocket } from "ws";
import type { NotificationLevel } from "./core/schemas.js";
import type { EventBus } from "./event-bus.js";
import { isWebSocketEventDeliverable } from "./event-support.js";
import { parsePrincipalHeader } from "./http/helpers.js";
import type { MessageLayerService } from "./service.js";
import { NotFoundError, PermissionError, ValidationError } from "./types.js";
import type { DomainEvent, NotifiedReplay, Principal, StreamType } from "./types.js";
import { parseClientFrame } from "./ws-frames.js";
import type { SubscribeMessage, WsServerFrame } from "./ws-frames.js";

export type WebSocketServerHandle = {
  readonly wss: WebSocketServer;
  readonly close: () => Promise<void>;
};

type Subscription = {
  /** Resolves when the replay is sent, or when there is none. */
  readonly started: Promise<void>;
  readonly stop: () => void;
};

type SendFrame = (frame: WsServerFrame) => void;

type ConnectionContext = {
  readonly principal: Principal;
  readonly service: MessageLayerService;
  readonly bus: EventBus;
  readonly subscriptions: Map<string | null, Subscription>;
  readonly turns: Map<string | null, Promise<void>>;
  readonly send: SendFrame;
  readonly isOpen: () => boolean;
  readonly logger: (message: string) => void;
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

/** Starts a subscription. Returns the frame that says why it failed, or null. */
const findRefusal = async (
  ctx: ConnectionContext,
  start: () => Promise<void>,
): Promise<WsServerFrame | null> => {
  try {
    await start();

    return null;
  } catch (error) {
    if (error instanceof PermissionError) {
      return { type: "error", error: error.message, code: "PERMISSION_DENIED" };
    }

    if (error instanceof NotFoundError) {
      return { type: "error", error: error.message, code: "NOT_FOUND" };
    }

    if (error instanceof ValidationError) {
      return { type: "error", error: error.message };
    }

    ctx.logger(`[ws] subscribe failed: ${String(error)}`);

    return { type: "error", error: "internal error" };
  }
};

const sendReplay = (ctx: ConnectionContext, streamId: string, replay: NotifiedReplay): void => {
  const { events, lastSeq, notificationLevel } = replay;

  for (const event of events) {
    if (isWebSocketEventDeliverable(event)) {
      ctx.send({ type: "event", event });
    }
  }

  ctx.send({ type: "subscribed", streamId, lastSeq, notificationLevel });
};

/** The access check of a subscription without a stream. Each event has one of its own. */
const assertCanFollowAll = async (ctx: ConnectionContext, msg: SubscribeMessage): Promise<void> => {
  if (msg.fromSeq !== undefined || msg.streamType !== undefined) {
    throw new ValidationError("fromSeq and streamType need a streamId");
  }

  await ctx.service.assertOrgActor(ctx.principal);
};

type Verdict = { readonly notified: boolean; readonly denial: string | null };

type EventCheck = {
  /** Without one, the events of streams that the principal can't read are passed over. */
  readonly stream: { readonly streamId: string; readonly streamType: StreamType } | null;
  readonly notificationLevel: NotificationLevel | undefined;
};

/** What to do with a live event. A denial ends the subscription. */
const judgeEvent = async (
  ctx: ConnectionContext,
  event: DomainEvent,
  { stream, notificationLevel }: EventCheck,
): Promise<Verdict> => {
  const { actorId } = ctx.principal;

  try {
    const [notified] = await ctx.service.listNotifiedActors(event, {
      actorIds: [actorId],
      notificationLevel,
    });

    // Whoever is notified can read the stream.
    if (notified !== undefined || stream === null) {
      return { notified: notified !== undefined, denial: null };
    }
  } catch (error) {
    ctx.logger(`[ws] notification check failed: ${String(error)}`);

    return { notified: false, denial: "subscription revoked" };
  }

  const denial = await findDenial(ctx, stream.streamId, stream.streamType);

  return { notified: false, denial };
};

/**
 * Replays the stream, then forwards its live events in the order they were published.
 *
 * It listens before it reads the replay, since an event published while the replay is on its way
 * would be in neither. Every live event has its access check at once, so that it answers for the
 * moment of the event, and then waits for the replay and the events before it.
 *
 * Without a stream it forwards the live events of every stream the principal can read, and passes
 * over those of the others.
 */
const openSubscription = (ctx: ConnectionContext, msg: SubscribeMessage): Subscription => {
  const { streamId, fromSeq = 0, notificationLevel } = msg;
  const live = { streamType: msg.streamType ?? "channel", active: true };
  /** The client has every event up to here, since a replay never ends within a position. */
  let lastSeq = fromSeq;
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
  const check = async (event: DomainEvent): Promise<Verdict> => {
    const stream = streamId === null ? null : { streamId, streamType: live.streamType };
    const verdict = await judgeEvent(ctx, event, { stream, notificationLevel });

    if (verdict.denial !== null) {
      detach();
    }

    return verdict;
  };

  const forward = async (event: DomainEvent, checked: Promise<Verdict>): Promise<void> => {
    // An unsubscribe that waited for the replay goes first, and ends the subscription.
    const [{ notified, denial }] = await Promise.all([checked, ctx.turns.get(streamId)]);

    if (!live.active) {
      return;
    }

    if (denial !== null) {
      stop();
      ctx.send({ type: "error", error: denial, code: "PERMISSION_DENIED", streamId });
      ctx.send({ type: "unsubscribed", streamId });
    } else if (notified && (event.streamSeq === null || event.streamSeq > lastSeq)) {
      ctx.send({ type: "event", event });
    }
  };

  const listen = (): (() => void) =>
    ctx.bus.subscribe(
      (event) => {
        if (isWebSocketEventDeliverable(event)) {
          const checked = check(event);

          queue = queue.then(async () => forward(event, checked));
        }
      },
      streamId === null
        ? { orgId: ctx.principal.orgId }
        : { orgId: ctx.principal.orgId, streamId },
    );

  const startStream = async (id: string): Promise<void> => {
    const stream = await ctx.service.describeStream(ctx.principal, id, msg.streamType);

    live.streamType = stream.streamType;

    if (!live.active) {
      return;
    }

    stopListening = listen();

    const replay = await ctx.service.replayNotified(ctx.principal, id, {
      streamType: live.streamType,
      fromSeq,
      notificationLevel,
    });

    if (!live.active) {
      return;
    }

    ({ lastSeq } = replay);
    sendReplay(ctx, id, replay);
  };

  const startAll = async (): Promise<void> => {
    await assertCanFollowAll(ctx, msg);

    if (live.active) {
      stopListening = listen();
      ctx.send({ type: "subscribed", streamId: null });
    }
  };

  const start = async (): Promise<void> => {
    const refusal = await findRefusal(ctx, async () =>
      streamId === null ? startAll() : startStream(streamId),
    );

    if (refusal !== null) {
      stop();
      ctx.send(refusal);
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
const inTurn = (
  ctx: ConnectionContext,
  streamId: string | null,
  handle: () => Promise<void> | void,
): void => {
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
  const subscriptions = new Map<string | null, Subscription>();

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
