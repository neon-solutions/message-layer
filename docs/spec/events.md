# Events

message-layer exposes domain changes as a stream of typed events. Events are
the primary mechanism for tailing a conversation, replaying state, and
driving external runtimes.

## Shape

```json
{
  "type": "message.appended",
  "payload": { ... },
  "streamSeq": 42,
  "createdAt": "2026-04-20T12:34:56.789Z"
}
```

| Field        | Type                          | Description                                                       |
|--------------|-------------------------------|-------------------------------------------------------------------|
| `type`       | `EventType`                   | See table below.                                                  |
| `payload`    | object                        | Event-specific payload.                                           |
| `streamSeq`  | number \| null                | Present when the event belongs to a specific stream.              |
| `createdAt`  | string (ISO-8601)             | Server-assigned timestamp.                                        |

## Event types

| Type                           | Scope      | Purpose                                                |
|--------------------------------|------------|--------------------------------------------------------|
| `org.created`                  | org        | An org was created.                                    |
| `channel.created`              | stream     | A channel (stream) was created.                        |
| `thread.created`               | stream     | A thread (stream) was created.                         |
| `message.appended`             | stream     | A new message landed on a stream.                      |
| `mention.recorded`             | stream     | A mention part targeted an actor in the same org.      |
| `command.invoked`              | stream     | A command part invocation was appended to a stream. Payload includes `commandId` and `ownerActorId` when the command is registered; both are `null` for unregistered commands. |
| `command.registration_requested` | org    | An actor requested a slash command registration; opens a `command:register` permission request. |
| `command.registered`           | org        | An admin approved a command registration; the command is now active. |
| `command.deleted`              | org        | A registered command was disabled by its owner or an admin. |
| `message.edited`               | stream     | The author replaced a message's parts. |
| `message.redacted`             | stream     | A message was redacted; content is no longer readable. |
| `membership.updated`           | org        | An actor's membership changed.                         |
| `cursor.updated`               | stream     | An actor's read cursor moved.                          |
| `grant.created`                | org        | A capability grant was issued.                         |
| `grant.revoked`                | org        | A grant was revoked.                                   |
| `permission_request.created`   | org        | An actor requested a capability.                       |
| `permission_request.resolved`  | org        | A permission request was approved or denied.           |
| `privacy_policy.updated`       | org        | The org's privacy policy changed.                      |
| `artifact.registered`          | stream     | An artifact was registered against a stream.           |
| `artifact.deleted`             | stream     | An artifact was soft-deleted.                          |
| `memory.promoted`              | org        | A derived memory unit was promoted org-wide.           |
| `audit.logged`                 | org        | An audit entry was appended.                           |
| `client.registered`            | org        | A client endpoint was registered.                      |

`message.appended`, `message.edited` and `message.redacted` each take the next
`streamSeq` of their stream. `mention.recorded` and `command.invoked` share the
`streamSeq` of the append or edit that caused them. All other events carry
`streamSeq: null` and are not replayed.

### Edits and redactions

```json
{
  "type": "message.edited",
  "streamId": "chn_01",
  "streamSeq": 43,
  "createdAt": "2026-06-15T18:31:00.000Z",
  "payload": {
    "orgId": "org_01",
    "streamId": "chn_01",
    "streamType": "channel",
    "messageId": "msg_01",
    "streamSeq": 42,
    "actorId": "act_01",
    "partCount": 1,
    "createdAt": "2026-06-15T18:30:00.000Z",
    "editedAt": "2026-06-15T18:31:00.000Z"
  }
}
```

The outer `streamSeq` is the position of the edit. `payload.streamSeq` is the
position of the message. Message events don't contain message content. Two other events do:
`mention.recorded` has the `label` of the mention, and `permission_request.created`
can have a preview of the message in `payload.context`. Both stay after an edit or a
redaction. Read the latest version with
`GET /v1/streams/:streamId/messages?afterSeq=<payload.streamSeq - 1>&limit=1`.
For `message.redacted`, drop the content of `payload.messageId`.

An edit emits `mention.recorded` only for actors that the previous version didn't
mention.

Transport attribution note: `message.appended` payloads include `actorId`; bridge
transports may additionally annotate message part payloads with transport
metadata (for Telegram: `payload.transport = "telegram"` plus
`payload.telegram`). See [telegram-bridge.md](./telegram-bridge.md).

## Subscription semantics

Two transports expose the same event stream:

1. **HTTP replay** — `GET /v1/streams/:streamId/subscribe?fromSeq=N` returns
   events with `streamSeq > N` in `streamSeq` ascending order.
2. **WebSocket** — `GET /v1/ws` upgrades to a push channel that first
   replays events with `streamSeq > fromSeq` from the DB and then forwards
   live events from the in-process event bus as they are emitted.

Important transport note:

- Stream subscriptions (HTTP replay + WebSocket) are stream-scoped. Org-scope
  events such as `permission_request.*`, `grant.*`, and `command.registered`
  are not delivered on a stream subscription.
- To react quickly to org-scope events, use the `webhooks` plugin or poll
  request/grant APIs explicitly (for example `GET /v1/permission-requests/:id`).

Both transports check privacy: subscribing to a private stream that the
principal is not a member of yields a `403` (HTTP) or a `PERMISSION_DENIED`
error frame (WebSocket).

- Ordering: events returned within a single stream are strictly ordered by
  `streamSeq`. Clients that process events in returned order will observe
  causally consistent state.
- Replayability: events are durable. Calling subscribe with the same
  `fromSeq` always returns the same prefix of events, up to events created
  after the call.
- Gaps: the `streamSeq` values of a stream's events are gap-free. If a client
  that follows events sees a gap, it MUST treat that as a bug and resynchronize.
  A replay page never ends between two events of the same position.
  Message lists have gaps where a message was edited or redacted.
- At-least-once vs exactly-once: replay is exactly-once from the server side
  (the same event has the same `streamSeq` forever). Clients that combine
  subscribe with push-based delivery MUST be prepared to deduplicate. Compare
  `streamSeq` for `message.*` events, and `(streamSeq, payload.messageId,
  payload.partIndex)` for `mention.recorded` and `command.invoked`, which share
  the `streamSeq` of their message.

## Audit log

All event appends are mirrored into a per-org append-only audit log with
hash-chained entries. Authenticated principals holding the `audit:read`
scope can export the raw log via `GET /v1/audit/rows` and recompute the
chain via `GET /v1/audit/verify`; both endpoints are read-only and do not
permit mutation.

Entries for appends and edits have no message text. What a message said before
each edit is stored outside the hash chain, so a redaction can remove it, and is read with
`GET /v1/audit/messages/:messageId/versions`.
