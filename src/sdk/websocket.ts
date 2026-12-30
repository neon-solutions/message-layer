import { Result, Schema } from "effect";
import { formatSchemaError } from "../core/schemas.js";
import type { Principal } from "../types.js";
import { WebSocketFrameSchema } from "./schemas.js";
import type { NotificationLevel, WebSocketEvent, WebSocketHandle } from "./types.js";

export type SubscriptionScope = {
  /** Replaces your notification settings for this subscription. */
  readonly notificationLevel?: NotificationLevel;
};

export type StreamScope = SubscriptionScope & {
  /** Left out, the server finds it by the id. */
  readonly streamType?: "channel" | "thread";
  readonly fromSeq?: number;
};

type SubscriptionCallbacks = {
  readonly onEvent: (event: WebSocketEvent) => void;
  readonly onError?: (error: Error) => void;
  readonly onClose?: () => void;
  readonly WebSocket?: typeof globalThis.WebSocket;
};

export type SubscribeOptions = StreamScope & SubscriptionCallbacks;

export type SubscribeAllOptions = SubscriptionScope & SubscriptionCallbacks;

const toWebSocketBaseUrl = (baseUrl: string): string => {
  if (baseUrl.startsWith("https://")) {
    return `wss://${baseUrl.slice("https://".length)}`;
  }

  if (baseUrl.startsWith("http://")) {
    return `ws://${baseUrl.slice("http://".length)}`;
  }

  return baseUrl;
};

export const webSocketUrl = (
  baseUrl: string,
  principal: Principal | undefined,
  extraParams: Readonly<Record<string, string>> = {},
): string => {
  const identity = principal === undefined ? [] : [["principal", JSON.stringify(principal)]];
  const qs = new URLSearchParams([...identity, ...Object.entries(extraParams)]).toString();

  return `${toWebSocketBaseUrl(baseUrl)}/v1/ws${qs.length > 0 ? `?${qs}` : ""}`;
};

export const subscribeFrame = (
  streamId: string,
  { streamType, fromSeq = 0, notificationLevel }: StreamScope,
): string => JSON.stringify({ type: "subscribe", streamId, streamType, fromSeq, notificationLevel });

export const subscribeAllFrame = ({ notificationLevel }: SubscriptionScope): string =>
  JSON.stringify({ type: "subscribe", streamId: null, notificationLevel });

const FrameTextSchema = Schema.fromJsonString(Schema.Unknown);

const handleFrame = (text: string, options: SubscriptionCallbacks): void => {
  const parsed = Schema.decodeResult(FrameTextSchema)(text);

  if (Result.isFailure(parsed)) {
    options.onError?.(new Error("WebSocket received invalid JSON frame"));

    return;
  }

  const decoded = Schema.decodeUnknownResult(WebSocketFrameSchema)(parsed.success);

  if (Result.isFailure(decoded)) {
    options.onError?.(
      new Error(`WebSocket received unexpected frame: ${formatSchemaError(decoded.failure)}`),
    );

    return;
  }

  const frame = decoded.success;

  if (frame.type === "event" && frame.event !== undefined) {
    options.onEvent(frame.event);
  } else if (frame.type === "error" && options.onError !== undefined) {
    options.onError(new Error(frame.error ?? "WebSocket error"));
  }
};

/** The callbacks of the Promise client. The Effect client has a `Stream` in `effect.ts`. */
export const openSubscription = (
  url: string,
  frame: string,
  options: SubscriptionCallbacks,
): WebSocketHandle => {
  const WebSocketConstructor = options.WebSocket ?? globalThis.WebSocket;
  const ws = new WebSocketConstructor(url);

  ws.addEventListener("open", () => {
    ws.send(frame);
  });

  ws.addEventListener("message", (message: MessageEvent) => {
    handleFrame(String(message.data), options);
  });

  ws.addEventListener("error", () => {
    options.onError?.(new Error("WebSocket connection error"));
  });

  ws.addEventListener("close", () => {
    options.onClose?.();
  });

  return {
    close: () => {
      ws.close();
    },
  };
};
