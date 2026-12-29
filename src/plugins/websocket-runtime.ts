import type { ServerPlugin } from "../plugins.js";
import type { WebSocketPluginOptions } from "./websocket.js";

// A copied plugin may override hooks. Only instantiate the exact objects returned by websocketPlugin.
export const websocketOptions = new WeakMap<ServerPlugin, WebSocketPluginOptions>();
