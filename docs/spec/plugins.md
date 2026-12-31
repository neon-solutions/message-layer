# Plugins

message-layer's plugin system extends the server with additional routes, event
handlers, and schema migrations without modifying core. The core service only
handles orgs, actors, channels, threads, messages, grants, permission requests,
artifacts, cursors, clients, and audit. Everything else is a plugin.

---

## Configuration

Plugins are passed to `startServer` as an array. Each plugin is a standalone subpath import:

```typescript
import { defaultServerConfig, startServer } from "message-layer";
import { requestLoggingPlugin } from "message-layer/plugins/request-logging";
import { healthMetaPlugin }     from "message-layer/plugins/health-meta";
import { apiKeyAuthPlugin }     from "message-layer/plugins/api-key-auth";
import { eventLoggerPlugin }    from "message-layer/plugins/event-logger";
import { webhookPlugin }        from "message-layer/plugins/webhooks";
import { websocketPlugin }      from "message-layer/plugins/websocket";
import { memoryPlugin }         from "message-layer/plugins/memory";
import { searchPlugin }         from "message-layer/plugins/search";
import { durableStreamsPlugin }  from "message-layer/plugins/durable-streams";

await startServer({
  config: {
    ...defaultServerConfig(),
    plugins: [
      requestLoggingPlugin({ prefix: "[app]" }),
      healthMetaPlugin({ version: "2.0.0" }),
      apiKeyAuthPlugin({ strict: true }),
      websocketPlugin(),
    ],
  },
});
```

Plugins can also be specified by string name via `PLUGINS` env var. A `config` in code is used instead of `MESSAGE_LAYER_CONFIG`, and its `plugins` list instead of `PLUGINS`, so put every plugin that the server needs in it, auth included:

```bash
PLUGINS=request-logging,websocket,webhooks node dist/server.js
```

Or as `{ name, options }` descriptors in `MESSAGE_LAYER_CONFIG`:

```bash
MESSAGE_LAYER_CONFIG='{"plugins":[{"name":"websocket"},{"name":"webhooks"}]}' \
  node dist/server.js
```

Plugins are started in declaration order. `setup` runs before `registerRoutes`.

---

## Plugin lifecycle

Each plugin is a plain object with optional lifecycle hooks:

```typescript
type ServerPlugin = {
  name: string;

  /** SQL migration statements for plugin-owned tables. */
  schemaSql?: PluginSchemaDef | PluginSchemaDef[];

  /** Called once at startup. Use to subscribe to events or wrap fetch. */
  setup?: (ctx: PluginRuntimeContext) => void | Promise<void>;

  /** Called after setup. Use to mount new HTTP routes on ctx.app. */
  registerRoutes?: (ctx: PluginRuntimeContext) => void | Promise<void>;

  /**
   * Convenience hook called for every DomainEvent on the shared bus.
   * Equivalent to calling ctx.bus.subscribe in setup.
   */
  onEvent?: (event: DomainEvent, ctx: PluginRuntimeContext) => void | Promise<void>;

  /**
   * Release resources on shutdown or failed startup. This can run after
   * setup throws, so release only the resources the plugin acquired.
   */
  dispose?: () => void | Promise<void>;
};
```

### `PluginRuntimeContext`

```typescript
type PluginRuntimeContext = {
  app: MessageLayerHttpApp; // Effect HTTP application — mount routes here
  db: SqlDatabase;      // raw DB access (use sparingly; prefer service methods)
  service: MessageLayerService; // the core service
  bus: EventBus;        // in-process event bus
  config: ServerConfig; // resolved server config
  logger: (msg: string) => void; // write to the server log
  env: NodeJS.ProcessEnv; // environment variables passed at startup
  wrapFetch: (wrapper: FetchWrapper) => void; // inject HTTP middleware
};
```

### `wrapFetch`

`ctx.wrapFetch` wraps the HTTP app's `fetch` handler with a middleware function.
Wrappers are applied in declaration order (first plugin = outermost wrapper).

```typescript
ctx.wrapFetch((next) => async (request, ...args) => {
  // before request
  const response = await next(request, ...args);
  // after response
  return response;
});
```

---

## Built-in plugins

### `request-logging`

Logs every HTTP request with method, path, status code, and response time.

| Option | Type | Default | Description |
|---|---|---|---|
| `prefix` | `string` | `"[ml]"` | Prefix prepended to each log line. |

```typescript
{ name: "request-logging", options: { prefix: "[myapp]" } }
```

---

### `health-meta`

Adds a `GET /health/meta` endpoint with server metadata.

| Option | Type | Default | Description |
|---|---|---|---|
| `includeAdapter` | `boolean` | `true` | Include the storage adapter name in the response. |
| `version` | `string` | _(none)_ | Optional version string to include. |

```typescript
{ name: "health-meta", options: { version: "1.2.3" } }
```

Response:

```json
{ "ok": true, "adapter": "pglite", "version": "1.2.3", "plugins": ["health-meta"] }
```

---

### `api-key-header-auth`

Guards every `/v1/*` route with a static shared secret. Useful when the server
is exposed over the public internet. See
[authentication.md](./authentication.md#server-level-api-key-gating) for the
full deployment pattern.

| Option | Type | Default | Description |
|---|---|---|---|
| `headerName` | `string` | `"x-api-key"` | Header the client sends the key in. |
| `envKey` | `string` | `"MESSAGE_LAYER_API_KEY"` | Env variable holding the expected key. |
| `protectedPrefixes` | `string[]` | `["/v1/"]` | URL path prefixes that require auth. |
| `strict` | `boolean` | `false` | Return `503` if the env variable is unset (prevents accidental open-access deployments). |

```typescript
{
  name: "api-key-header-auth",
  options: {
    strict: true,
    headerName: "x-ml-secret",
    envKey: "MY_ML_SECRET",
  }
}
```

Corresponding SDK usage:

```typescript
const client = new MessageLayerClient({
  baseUrl: "https://ml.example.com",
  apiKey: process.env.MY_ML_SECRET,
  apiKeyHeader: "x-ml-secret",
  principal: { ... },
});
```

---

### `event-logger`

Logs every `DomainEvent` emitted by the core service.

| Option | Type | Default | Description |
|---|---|---|---|
| `prefix` | `string` | `"[event]"` | Prefix prepended to each log line. |

---

### `webhooks`

Delivers domain events to registered subscriber URLs via outbound HTTP POST.

**Routes added:**

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/webhooks/subscriptions` | Register a webhook subscription. Requires `webhook:subscribe`. |
| `GET` | `/v1/webhooks/subscriptions` | List subscriptions. Requires `webhook:read`. |
| `PATCH` | `/v1/webhooks/subscriptions/:id` | Enable or disable a subscription. |

**Delivery:** when a matching event fires, the plugin POSTs the event payload
as JSON to the subscription's `endpoint`. Delivery is best-effort and
fire-and-forget (no retry logic in the built-in implementation). An event of a
stream is delivered when it [notifies](./events.md#notification-levels) the
actor who created the subscription. `notificationLevel` replaces that actor's
settings for one subscription.

Subscription body:

```json
{
  "endpoint": "https://my-app.com/hooks",
  "eventTypes": ["message.appended", "permission_request.created"],
  "streamId": "channel_abc123"
}
```

---

### `telegram-bridge`

See [telegram-bridge.md](./telegram-bridge.md) for the full lifecycle and data
model contract.

This plugin defines an explicit one-chat Telegram projection for a single
human + channel binding:

- inbound Telegram messages append to message-layer as the bound human actor
- outbound agent/app channel replies project to the same Telegram chat when they
  [notify](./events.md#notification-levels) that human
- message-layer remains canonical for permissions, privacy, and audit

```typescript
import { defaultServerConfig, startServer } from "message-layer";
import { telegramBridgePlugin } from "message-layer/plugins/telegram-bridge";

await startServer({
  config: {
    ...defaultServerConfig(),
    plugins: [
      telegramBridgePlugin({
        publicBaseUrl: "https://ml.example.com",
        webhookSecretSigningKey: process.env.TELEGRAM_WEBHOOK_SECRET_KEY!,
      }),
    ],
  },
});
```

Telegram sends no API key, so `apiKeyAuthPlugin` answers its webhook requests with 401. With both plugins, let a proxy add the key to requests for `{mountPath}/webhook/`, which the bridge checks against the secret that it gave Telegram.

**Routes added:**

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/bridges/telegram/setups` | Register bot token and create setup. |
| `GET` | `/v1/bridges/telegram/setups` | List setups. |
| `GET` | `/v1/bridges/telegram/setups/:setupId` | Read setup status and binding. |
| `POST` | `/v1/bridges/telegram/setups/:setupId/disable` | Disable setup. |
| `POST` | `/v1/bridges/telegram/setups/:setupId/rotate-webhook-secret` | Rotate webhook secret and re-register webhook. |
| `POST` | `/v1/bridges/telegram/webhook/:setupId` | Telegram webhook ingress endpoint. |

| Option | Type | Default | Description |
|---|---|---|---|
| `mountPath` | `string` | `"/v1/bridges/telegram"` | Base route path for setup + webhook endpoints. |
| `publicBaseUrl` | `string` | `process.env.PUBLIC_BASE_URL` | Public HTTPS origin used to derive webhook URLs. |
| `webhookSecretSigningKey` | `string` | `process.env.TELEGRAM_WEBHOOK_SECRET_KEY` | Server-side secret used to derive per-setup webhook secret tokens and encrypt bot tokens at rest. |
| `telegramApiBaseUrl` | `string` | `"https://api.telegram.org"` | Telegram Bot API origin (override in tests/self-hosted gateways). |
| `requestTimeoutMs` | `number` | `5000` | Timeout for Telegram API calls (`getMe`, `setWebhook`, `deleteWebhook`, `sendMessage`). |

See [http-api.md](./http-api.md) for full request/response shapes.

---

### `connect`

Shares one channel with another message-layer instance. Messages are signed with Ed25519 and sent over HTTPS, and undelivered ones are retried in order.

```typescript
{
  name: "connect",
  options: {
    connections: [
      {
        id: "acme-globex",
        channelId: "ch_...",
        peer: {
          name: "globex",
          url: "https://chat.globex.example/connect",
          publicKey: "<globex public key>",
        },
      },
    ],
  },
}
```

Requires `CONNECT_PRIVATE_KEY` or `privateKey`. See [connect.md](./connect.md) for options, what is shared, the protocol and serverless hosts.

---

### `memory`

Turns the text of messages into **memory units** through a `MemoryEngine`:

| Engine | Units |
|---|---|
| `sentenceMemory()` (default) | A short message, or each sentence of a longer one. No model. |
| `mastraMemory({ model })` from `message-layer/plugins/memory/mastra` | Dated observations that a model writes about up to 50 messages of a stream. |

`memoryPlugin({ engine, index })` takes any `MemoryEngine`, and any `SearchIndexFactory` of the
`search` plugin for `/v1/memory/search`. The same text twice in a stream is one unit, with the
messages of both in `memory_source_messages`. A promoted unit takes no more messages, since the
whole org reads it: the same text later is a unit of its own. The event names the messages that the
unit had when it was approved (`sources`), and the promotion holds for those.

Messages wait in `memory_messages` until the engine's batch is full or old enough. A server claims
a batch before it reads it, so several servers read each message once. Units are stored only if no
message of the batch has changed meanwhile. A unit whose source was edited, redacted or deleted is
left out of every response, then deleted, and the other messages of its batch wait to be read
again. If the engine made the same text from other messages alone, the unit stays with those. At
start the plugin makes up for what happened while it was off. The engine that started last is the
one that reads: servers with another `engine.id` stop. A message that comes to one of those waits
until the stream gets another message on a server that reads, or one starts. A new `engine.id` deletes
the units that aren't promoted and reads all messages again.

Source `streamId`, `streamType`, and `visibility` are snapshotted at
insertion time, matching the AGENTS.md rule that derived data must never
be more visible than its source unless explicitly promoted via the audited
`recordMemoryPromotion` core hook (which emits the `memory.promoted`
event consumed by this plugin).

**Routes added:**

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/v1/memory?streamId=…` | List memory units bound to a stream. |
| `GET` | `/v1/memory?promoted=true` | List org-wide promoted memory. |
| `GET` | `/v1/memory/search?q=…` | Search visible memory by keyword, and by meaning with an embedder. |
| `GET` | `/v1/memory/:memoryId` | Fetch a single unit (with provenance). |
| `POST` | `/v1/memory/:memoryId/promote` | Promote a unit org-wide (requires `memory:promote`). |

The plugin exposes a tiny in-process composition adapter:
`registerMemoryIndexProvider(handler)` from `message-layer/plugins/memory`
lets other plugins (the built-in `search` plugin uses it) subscribe to
`MemoryIndexEvent`s. Composition is optional — memory works standalone
and `search` works without `memory`.

See [http-api.md](./http-api.md) for full request/response shapes.

---

### `search`

Privacy-aware search by keyword, and optionally by meaning, across the core entities the message-layer
manages: actors (`human` / `agent` / `app`), channels, threads, messages
(including threaded messages), and — when the `memory` plugin is enabled
— derived memory units. The plugin owns its own `search_documents` table
(plus a small composition adapter) and is populated by domain events:

| Event                          | Effect                            |
|--------------------------------|------------------------------------|
| `membership.updated` (org)     | upsert `actor` document            |
| `channel.created`              | upsert `channel` document          |
| `audit.logged` (`channel.deleted`) | delete the documents of the channel and its threads |
| `thread.created`               | upsert `thread` document           |
| `message.appended`             | upsert `message` document          |
| `message.edited`               | replace the `message` document, delete `memory` documents made from the old version |
| `message.redacted`             | delete the `message` document and `memory` documents made from it |
| `MemoryIndexEvent` (composition) | upsert / delete `memory` document |

Every result is privacy-filtered by delegating to the same core service
methods used by the rest of the system (`assertCanReadStream`, org
membership checks). Promoted memory is readable across streams the way
the core promotion contract requires, but private message and thread
content never leaks.

`searchPlugin({ index })` takes the index that ranks the documents:

| Index | Keyword search | Search by meaning, with `{ embedder }` |
|---|---|---|
| `postgresSearch()` (default) | Postgres full-text search on any Postgres or PGlite, ranked like BM25 | pgvector 0.8+ (HNSW) |
| `lakebaseSearch()` | BM25 with `lakebase_text` on Neon and Databricks Lakebase, Postgres 16+ | `lakebase_vector` (ANN) |

With an `embedder`, such as `openAiEmbedder({ baseUrl, apiKey, model, dimensions })`,
the text of messages and memory units is sent to that provider in the
background, and both rankings are combined with reciprocal rank fusion.
`SearchIndexFactory` and `Embedder` are the contracts for other engines
and providers.

**Routes added:**

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/v1/search?q=…` | Mixed-entity ranked search. Supports `entityTypes`, `streamId`, `actorType`, `limit`. |
| `GET` | `/v1/search/suggest?q=…` | Lightweight autosuggest for actors, channels, and threads. |

See [http-api.md](./http-api.md) for full request/response shapes.

---

### `websocket`

Attaches a WebSocket server to the HTTP server after it is bound to a port. A
subscription gets the events that [notify](./events.md#notification-levels) its
principal.

| Option | Type | Default | Description |
|---|---|---|---|
| `path` | `string` | `"/v1/ws"` | WebSocket endpoint path. |

```typescript
import { defaultServerConfig, startServer } from "message-layer";
import { websocketPlugin } from "message-layer/plugins/websocket";

await startServer({ config: { ...defaultServerConfig(), plugins: [websocketPlugin()] } });
```

Via env: `PLUGINS=websocket`.

---

### `durable-streams`

Append-only named streams with optional TTL, consumer checkpoints, and
SSE tail-reads. Designed for progressive agent output (token streaming),
async task queues, and any pipeline where the consumer needs resumable reads
before the final message is committed to a channel.

**Routes added:**

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/durable-streams` | Create a durable stream. |
| `POST` | `/v1/durable-streams/:id/chunks` | Append text chunks. |
| `GET` | `/v1/durable-streams/:id/read` | Read chunks (polling or long-poll). |
| `GET` | `/v1/durable-streams/:id/tail` | SSE live stream of chunks. |
| `POST` | `/v1/durable-streams/:id/close` | Close the stream and persist a backup. |
| `POST` | `/v1/durable-streams/:id/commit` | Concat all chunks and write a message to the target channel/thread. |

See [http-api.md](./http-api.md) for full request/response shapes.

---

## Storage adapters

Storage adapters are separate subpath exports for the SQL database layer.

```typescript
import { pglite, createPgliteDatabase } from "message-layer/storage/pglite";
import { postgres, createPostgresDatabase } from "message-layer/storage/postgres";

// Config descriptors (pass to startServer as config.storage)
pglite("./.data/mydb")                  // { adapter: "pglite",    path: "./.data/mydb" }
pglite("memory://test")                 // { adapter: "pglite",    path: "memory://test" }
postgres("postgresql://user:pass@/db")  // { adapter: "postgres",  path: "<url>" }

// Direct database creation (for in-process embedding)
const db = await createPgliteDatabase("memory://test");
const pg = await createPostgresDatabase(process.env.DATABASE_URL!);
```

---

## Delivering notifications

`ctx.service.listNotifiedActors(event, { actorIds?, limit?, notificationLevel? })`
returns the actors an event notifies: they can read its stream and their level
lets it through. A plugin that delivers events to actors calls it for each event
instead of keeping settings of its own. `actorIds` limits the answer to those
actors, `limit: 1` tells whether anybody is notified, and `notificationLevel`
replaces the settings. An event without a stream notifies nobody.

## Writing a plugin

1. Create a factory function in `src/plugins/<your-plugin>.ts`:

```typescript
import type { PluginFactory } from "../plugins.js";

export const myPlugin: PluginFactory = (options = {}) => {
  const mountPath = String(options.mountPath ?? "/plugins/my-plugin");

  return {
    name: "my-plugin",

    // Optional: declare DB tables the plugin needs
    schemaSql: {
      name: "my-plugin-schema",
      sql: [
        `CREATE TABLE IF NOT EXISTS my_plugin_data (
           id TEXT PRIMARY KEY,
           org_id TEXT NOT NULL,
           value TEXT NOT NULL,
           created_at TEXT NOT NULL
         )`,
      ],
    },

    // Subscribe to events, wrap fetch, etc.
    setup(ctx) {
      ctx.bus.subscribe((event) => {
        if (event.type === "message.appended") {
          void ctx.logger(`[my-plugin] new message in ${event.streamId ?? "unknown"}`);
        }
      });
    },

    // Mount HTTP routes
    registerRoutes(ctx) {
      ctx.app.get(mountPath, (c) => c.json({ ok: true }));
    },

    // Called after the HTTP server is bound — use for WebSocket upgrades,
    // port-dependent setup, etc. Capture anything from setup() via closure.
    onServerBound(server) {
      // server is the live http.Server instance
    },
  };
};
```

2. Register it in `src/plugins.ts`:

```typescript
import { myPlugin } from "./plugins/my-plugin.js";

export const builtInPluginFactories: Record<string, PluginFactory> = {
  // ...existing plugins...
  "my-plugin": myPlugin,
};
```

3. Enable it:

```bash
PLUGINS=my-plugin node dist/server.js
```

4. Add an e2e test in `tests/e2e/plugins.test.ts` that exercises the observable
   behavior via the real HTTP app (see `makeHarness` in that file).
