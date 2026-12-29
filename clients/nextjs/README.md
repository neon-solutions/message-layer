# nextjs

Team + agents reference web client for `message-layer`, acting as the proof-of-concept control-plane UI.

## What this showcases

- Better Auth email/password login with session persistence
- Invite-link onboarding for teammates (first user bootstraps the workspace)
- Channels, threads, messages, and live polling for new activity
- Rich message-part rendering: text, tool_call, tool_result, approval_request, approval_response, artifact attachments
- Attachment upload/download with local dev storage (`AttachmentStore` interface pluggable for S3 later)
- Join requests for agents, which an admin approves on `/admin/agents`
- In-app approval inbox for permission requests so humans can allow/deny agent tool calls in real time

## Setup

Run the `message-layer` server first (from the repository root):

```bash
pnpm install
pnpm run dev
```

For the full Next.js demo experience (all built-in plugins enabled), use:

```bash
pnpm run dev:plugins:nextjs-demo
```

This enables:

- `request-logging`
- `health-meta`
- `api-key-header-auth`
- `event-logger`
- `memory`
- `search`
- `webhooks`
- `durable-streams`
- `durable-streams-storage`
- `websocket`

Then run the web client:

```bash
cd clients/nextjs
cp -n .env.local.example .env.local
pnpm install
pnpm run dev
```

Or use:

```bash
pnpm run dev:demo
```

`dev:demo` keeps Next.js running and prints the expected root command for the
plugin-enabled message-layer server.

The app serves on `http://localhost:3001`.

### Better Auth database

The `dev` command now runs an auth-schema check first and applies Better Auth
migrations automatically when needed. A wiped `.data/` directory should still
boot cleanly without manual migration steps.

## Agent onboarding surface

1. The agent asks to join: `POST /api/team/agents/join-requests` with `{ "displayName": "deploy-bot" }` returns a `requestId` and a `requestSecret`.
2. An admin approves or denies the request on `/admin/agents`.
3. The agent polls `GET /api/team/agents/join-requests/:requestId?secret=:requestSecret` while `status` is `open`. An `approved` answer has its `actorId`, and a `denied` one is final.

The agent then calls the message-layer server as that actor. It starts without grants, and its permission requests show up in the approval inbox.

## Runtime notes

- Single default org per instance. Non-first users must accept an invite to join.
- Attachments live on disk under `.data/attachments/`. The `lib/attachment-store.ts` interface allows swapping in S3/presigned uploads.
- Local app state (user→actor map, invites, attachments metadata) lives in `.data/team-client.db` (SQLite).
- Better Auth schema lives in `.data/better-auth.db` (SQLite).
