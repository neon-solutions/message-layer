# Connect

Connect shares one channel between two message-layer instances. Each instance keeps its own copy of the channel. Messages posted on one side are signed, sent over HTTPS and appended on the other side under an actor that stands for the remote author. Edits and redactions follow the same way.

Neither instance gets access to the other's database, API or other channels.

## Configuration

Each instance has one Ed25519 key pair. The private key stays on the instance. The two operators exchange public keys, which are not secret.

```ts
import { generateConnectKeyPair } from "message-layer/plugins/connect";

const { privateKey, publicKey } = generateConnectKeyPair();
```

A connection names a local channel, which has to exist, and the peer. Both sides use the same `id`, made of letters, digits and `. _ : -`.

```ts
{
  id: "acme-globex",
  channelId: "<local channel id>",
  peer: {
    name: "globex",
    url: "https://chat.globex.example/connect",
    publicKey: "<globex public key>",
  },
}
```

- `peer.name` is chosen locally and appears after every remote author's name, as in `Dana (globex)`.
- `peer.url` must be HTTPS. HTTP is accepted for loopback hosts only.
- At least one connection is required.
- A channel and a connection `id` belong together. Startup refuses a second connection on the channel and a different channel for the `id`, so sharing with another peer takes a new channel and a new `id`.
- A wrong `id` can be corrected until the first message was sent or received. Restart with the right one, and messages that were waiting are sent under it. Startup refuses the correction while another process is sending. If that process crashed, try again after twice `timeoutMs` plus 30 seconds.
- `peer.url` and `peer.publicKey` can change when the peer moves or replaces its key. Undelivered messages then go to the new address.

### Server plugin

```ts
plugins: [
  { name: "api-key-header-auth", options: { strict: true } },
  { name: "connect", options: { connections: [connection] } },
]
```

The channel has to exist before the plugin starts, so keep the database in persistent storage (`STORAGE_PATH`), create the channel and then add the plugin. Failed and rejected deliveries are in the server's log.

A peer needs to reach only `mountPath`. The `/v1` API trusts its `x-principal` header, so a server that a peer can reach also needs an [authentication plugin](authentication.md#server-level-api-key-gating) or a proxy that exposes only `mountPath`.

| Option | Type | Default | Description |
|---|---|---|---|
| `connections` | `ConnectConnection[]` | required | Channels to share. |
| `privateKey` | `string` | `process.env.CONNECT_PRIVATE_KEY` | This instance's private key. |
| `mountPath` | `string` | `"/connect"` | Route that receives deliveries. |
| `retryIntervalMs` | `number` | `30000` | How often undelivered messages are retried. A connection that keeps failing is retried less often, down to once every ten intervals. |
| `maxArtifactBytes` | `number` | `4194304` | Attachment bytes sent and accepted per message. `0` shares text only. |
| `timeoutMs` | `number` | `15000` | Timeout for one delivery, and for reading one attachment from storage. |

### Embedded and serverless hosts

```ts
import { createConnect, migrateConnect } from "message-layer/plugins/connect";

await migrateConnect(db); // once, with your other migrations

// At startup: messages posted before the first call for a connection are never shared.
const connect = await createConnect({ db, service, privateKey, connections: [connection] });

connect.fetch(request); // answer deliveries on your /connect route
connect.flush();        // send what is pending; call it after a post, edit or redaction and from a cron job
connect.retry();        // the same, but waits longer after each failure; call it from a frequent timer
connect.status();       // [{ id, pendingStreams, rejectedMessages, lastError, lastErrorAt }]
connect.stop();         // on shutdown, before the database closes
```

`createConnect` also takes `maxArtifactBytes`, `timeoutMs` and `retryIntervalMs` from the table above and a `logger`. Set `retryIntervalMs` to how often you call `retry`.

`flush` never rejects. A failure is logged, shown in `status()` and retried by the next `flush`. `lastError` stays after the connection recovers; everything was delivered when `pendingStreams` is 0.

Received attachments go to the service's storage adapter. `MessageLayer` keeps files in memory unless you pass one, so a serverless host needs durable storage such as `S3StorageAdapter`:

```ts
const service = new MessageLayer(db, { storage: new S3StorageAdapter({ bucket }) });
```

## What is shared

- Text, attachments and mentions in messages posted after the connection was first started, and in threads on those messages.
- Only the `text` of a text part is sent. Other payload fields stay local.
- A mention of a remote member arrives as a mention. A mention of anyone else arrives as `@label` text.
- A message with more than 1,000 parts is rejected.
- Every other part type arrives as the text `[<type> not shared]`.
- An attachment over the size limit arrives as `[attachment <filename> not shared: too large]`. A deleted attachment, or one that belongs to another channel or thread, arrives as `[attachment not shared]`. One the recipient's own limits refuse arrives as `[attachment <filename> refused]`.
- Private threads in a public channel stay local.
- An edit replaces the peer's copy, including its attachments. Edits made while the peer is unreachable arrive as the latest version.
- A redaction redacts the peer's copy and deletes the attachments that came with it. The reason stays local.
- Messages redacted before they were sent, and new replies in their threads, are not sent. Neither are later edits of those replies, edits of a reply whose answer from the peer got lost before the parent was redacted, or edits of any reply whose parent was redacted before version 0.4.0. Redacting such a reply still reaches the peer.
- Redacting a received message only affects your own copy, and later edits by its author don't bring it back.
- Both instances need version 0.4.0. An older peer rejects edits and redactions, keeps its copy as it was, and they count in the sender's `status()`.

Threads are matched by their parent message. If one side has several threads on the same message, they arrive in one thread.

## Local actors

- Each connection has an `app` actor named `<peer name> (connect)`. It is a member of the channel, so the member list shows that the channel is shared. Removing it pauses sharing in both directions until it is added back.
- Each remote author gets a local actor of the same type, created on their first message and added to the channel.
- Both keep the name they were created with. Changing `peer.name` or the remote author's name later doesn't rename them.
- Removing a remote author from the channel blocks them. Their next messages and edits are rejected and counted in the sender's `status()`. Redactions still apply.
- Received parts carry `payload.connect = { id, peer, author }`, plus `revision` once edited, so a reader of the message can tell where it came from.

Remote text is untrusted input. An agent that acts on channel messages should check `payload.connect`:

- A remote author can't remove it. A local author can add it to their own message, so don't treat it as proof of who wrote something. The message's actor is.
- Search and memory results don't include it, and memory merges the same text from several authors into one unit. When the author matters, read the source message.

## Delivery

- Order is kept per stream, and a parent message is always sent before its thread.
- A cursor per stream records what the peer has accepted. A message is retried until the peer accepts it or answers that it never will.
- Several hosts can run the same connection. One sends at a time, and it picks up messages the others stored.
- Deliveries are idempotent on the sender's message id, so a retry never creates a second copy.
- An edit or redaction applies only to messages that came from the same peer. For a message the recipient doesn't have, it is accepted and ignored.
- Messages that arrived through Connect are never sent on.

## Protocol

`POST <peer.url>` with a JSON body and four headers.

| Header | Value |
|---|---|
| `x-connect-id` | connection id |
| `x-connect-timestamp` | Unix seconds |
| `x-connect-digest` | SHA-256 of the body, base64url |
| `x-connect-signature` | Ed25519 signature, base64url |

The signature covers `message-layer-connect:v1`, the connection id, the recipient's public key, the timestamp and the digest, joined by newlines. Naming the recipient stops a peer from replaying a delivery to a third instance. The signature is checked before the body is read, the body must match the signed digest, and a timestamp more than five minutes off is refused.

```json
{
  "message": {
    "id": "…",
    "author": { "id": "…", "name": "Dana", "type": "human" },
    "parts": [
      { "type": "text", "text": "Which plan covers SSO?" },
      { "type": "mention", "actorId": "…", "label": "support" },
      { "type": "artifact", "filename": "plan.png", "contentType": "image/png", "content": "<base64>" }
    ]
  },
  "thread": { "parentMessageId": "…", "parentFrom": "sender" }
}
```

An edit has the same fields under `edit` and no `thread`. `revision` grows with every edit, and the recipient ignores one that isn't higher than what it has. A message that was edited before it was first sent also carries its `revision`.

```json
{ "edit": { "id": "…", "author": { "id": "…", "name": "Dana", "type": "human" }, "parts": [{ "type": "text", "text": "Which plan covers SAML?" }], "revision": 43 } }
```

```json
{ "redaction": { "id": "…" } }
```

`parentMessageId` is the id the parent message has on the instance where it was written, and `parentFrom` says whether that is the `sender` or the `recipient` of this delivery.

| Status | Meaning | Sender |
|---|---|---|
| `200` with `{ "messageId": "…" }` | Applied, or applied earlier. `null` when an edit or redaction is for a message the recipient doesn't have, or a post arrives after its redaction | moves on |
| `401` | Unknown connection, bad signature or stale timestamp | retries |
| `403` | The recipient paused sharing | retries |
| `413` | Body over the recipient's limit | resends without attachments, then counts it as rejected |
| `422` | This message can't be accepted | counts it as rejected and moves on |
| `503` | The recipient is still working on an earlier delivery of this message | retries |
| other | Temporary failure | retries |
