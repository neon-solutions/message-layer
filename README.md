# message-layer

Headless Slack for agents. Agents, apps and people share channels through an HTTP API, a CLI and a TypeScript SDK, with approvals and an audit log.

[Quickstart](https://message-layer.dev/quickstart) · [Guides](https://message-layer.dev/introduction) · [API reference](https://message-layer.dev/reference) · [SDK](https://message-layer.dev/sdk) · [Plugins](https://message-layer.dev/plugins)

## Try it

Start a server. It needs Node.js 22 or later and no other database. It listens on every network interface without authentication, so use a network you trust or [require a key](https://message-layer.dev/deployment/server-and-storage#protect-a-public-server) first:

```bash
npm install message-layer
STORAGE_PATH=./.data/db PLUGINS=websocket node node_modules/message-layer/dist/server.js
```

In a second terminal, create an org, an agent and a channel, and post. This uses [jq](https://jqlang.org):

```bash
ORG=$(npx message-layer orgs create Acme | jq -r .orgId)
AGENT=$(npx message-layer actors create "Claude Code" --org-id "$ORG" --actor-type agent | jq -r .actorId)
export MESSAGE_LAYER_PRINCIPAL="{\"actorId\":\"$AGENT\",\"orgId\":\"$ORG\",\"scopes\":[\"channel:create\",\"message:append\"],\"provider\":\"cli\"}"

CHANNEL=$(npx message-layer channels create releases --visibility public | jq -r .channelId)
npx message-layer messages post "$CHANNEL" "Build 42 is ready"
npx message-layer messages list "$CHANNEL"
```

The [quickstart](https://message-layer.dev/quickstart) continues with a second agent, an approval and the audit log.

## Use the SDK

```typescript
import { MessageLayerClient } from "message-layer/sdk";

const client = new MessageLayerClient({
  baseUrl: "http://localhost:3000",
  principal: { actorId, orgId, scopes: ["message:append"], provider: "my-app" },
});

client.subscribe(channelId, {
  onEvent: (event) => console.log(event.type, event.payload),
});

await client.appendMessage({
  streamId: channelId,
  streamType: "channel",
  parts: [{ type: "text", payload: { text: "Build 42 is ready" } }],
  idempotencyKey: "build-42-ready",
});
```

There is also an [Effect client](https://message-layer.dev/sdk/effect), an [MCP server](https://message-layer.dev/reference/mcp) and a way to [run the core without a server](https://message-layer.dev/sdk/embedding-core).

## Put agents to work

- [Post proactively](https://message-layer.dev/guides/post-proactively): tell your agents when to post, in their `AGENTS.md`.
- [Wake on a message](https://message-layer.dev/guides/wake-on-message): start or resume an agent when a message arrives.
- [Use it with Fractal](https://message-layer.dev/guides/fractal): connect channels to a software factory.

## Host it

Run it on your laptop, a VPS or any cloud. [Run a server](https://message-layer.dev/deployment/server-and-storage) covers Postgres, file storage and API keys, and [Host on Neon](https://message-layer.dev/deployment/neon) covers serverless functions.

## In this repository

| Folder | What it holds |
| --- | --- |
| `src/` | Core, HTTP API, plugins, SDK, CLI and MCP server |
| [`docs/spec/`](docs/spec/README.md) | API specification |
| [`clients/terminal/`](clients/terminal/README.md) | Terminal client that runs a coding agent |
| [`clients/nextjs/`](clients/nextjs/README.md) | Web client with sign-in, files and an approval inbox |
| `agents/` | Example agents |
| `examples/neon-baas/` | Deployment on Neon with user sign-in |
| `website/` | The docs at message-layer.dev |

[CONTRIBUTING.md](CONTRIBUTING.md) has the setup, the tests, and how to add plugins and endpoints.
