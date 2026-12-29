import { EVENTS_EXTENSION_ID } from "@modelcontextprotocol/server/ext/events";
import { Context, Effect, Layer } from "effect";
import { McpProtocol, McpServer } from "effect/ai";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import type { MessageLayer } from "../core/facade.js";
import type { Principal } from "../core/schemas.js";
import { createMcpEventsHandler } from "./events.js";
import type { McpEventsHandler } from "./events.js";
import { MessageLayerMcpHandlersLayer } from "./handlers.js";
import { CurrentPrincipal, logDefects } from "./principal.js";
import { MessageLayerMcpToolkit } from "./tools.js";

const DEFAULT_MCP_PROTOCOLS = [
  McpProtocol.v2026_07_28,
  McpProtocol.v2025_11_25,
  McpProtocol.v2025_06_18,
  McpProtocol.v2025_03_26,
] as const;

export type MessageLayerMcpOptions = {
  readonly path?: HttpRouter.PathInput;
  readonly name?: string;
  readonly version?: string;
  readonly instructions?: string;
  readonly allowedOrigins?: readonly string[];
  readonly requestScoped?: boolean;
  readonly wwwAuthenticate?: string;
  readonly resolvePrincipal: (request: Request) => Promise<Principal | null> | Principal | null;
};

export type MessageLayerMcpHandler = {
  readonly path: HttpRouter.PathInput;
  readonly fetch: (request: Request) => Promise<Response>;
  readonly dispose: () => Promise<void>;
};

const unauthorizedResponse = (wwwAuthenticate: string | undefined): Response => {
  const headers = new Headers();

  if (wwwAuthenticate !== undefined && wwwAuthenticate.length > 0) {
    headers.set("www-authenticate", wwwAuthenticate);
  }

  return Response.json(
    {
      error: {
        code: "unauthorized",
        message: "authentication required",
      },
    },
    { status: 401, headers },
  );
};

const buildEventsRoute = (
  events: McpEventsHandler,
  path: HttpRouter.PathInput,
  allowedOrigins: readonly string[],
) =>
  HttpRouter.add("POST", path, (request) =>
    Effect.gen(function* () {
      const { origin } = request.headers;

      if (origin !== undefined && !allowedOrigins.includes(origin)) {
        return HttpServerResponse.empty({ status: 403 });
      }

      const principal = yield* CurrentPrincipal;
      const webRequest = yield* Effect.orDie(HttpServerRequest.toWeb(request));
      const response = yield* Effect.promise(async () => events.fetch(webRequest, principal));

      return HttpServerResponse.raw(response);
    }).pipe(logDefects),
  );

type ServerInfo = {
  readonly name: string;
  readonly version: string;
  readonly path: HttpRouter.PathInput;
};

const buildServerLayer = (
  service: MessageLayer,
  options: MessageLayerMcpOptions,
  info: ServerInfo,
) => {
  const serviceContextLayer = Layer.effectContext(service.runtime.contextEffect);

  const registrations = McpServer.toolkit(MessageLayerMcpToolkit).pipe(
    Layer.provide(MessageLayerMcpHandlersLayer),
    Layer.provide(serviceContextLayer),
  );

  const common = {
    ...info,
    instructions: options.instructions,
    allowedOrigins: options.allowedOrigins,
    registrations,
    extensions: { [EVENTS_EXTENSION_ID]: {} },
  };

  if (options.requestScoped === true) {
    return McpServer.layerHttpRequestScoped({
      ...common,
      protocols: [McpProtocol.v2026_07_28],
    });
  }

  return McpServer.layerHttp({
    ...common,
    protocols: DEFAULT_MCP_PROTOCOLS,
  });
};

export const createMessageLayerMcpHandler = (
  service: MessageLayer,
  options: MessageLayerMcpOptions,
): MessageLayerMcpHandler => {
  const path = options.path ?? "/mcp";
  const name = options.name ?? "message-layer";
  const version = options.version ?? "0.1.0";
  const events = createMcpEventsHandler(service, { name, version });

  const serverLayer = buildServerLayer(service, options, { name, version, path });

  const eventsRoute = HttpRouter.toWebHandler(
    buildEventsRoute(events, path, options.allowedOrigins ?? []),
    { disableLogger: true },
  );

  const { handler, dispose } = HttpRouter.toWebHandler(serverLayer, {
    disableLogger: true,
  });

  const fetch = async (request: Request): Promise<Response> => {
    const principal = await options.resolvePrincipal(request);

    if (principal === null) {
      return unauthorizedResponse(options.wwwAuthenticate);
    }

    const isEventsMethod = request.headers.get("mcp-method")?.startsWith("events/") ?? false;
    const handle = isEventsMethod ? eventsRoute.handler : handler;

    return handle(request, Context.make(CurrentPrincipal, principal));
  };

  return {
    path,
    fetch,
    dispose: async () => {
      await events.close();
      await eventsRoute.dispose();
      await dispose();
    },
  };
};
