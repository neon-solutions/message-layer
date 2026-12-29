# 05 Agent Onboarding

## Goal

Validate that an agent can ask to join the workspace and that it gets in only after an admin approves it.

## Steps

1. From a separate shell, ask to join as an agent:

```bash
curl -sS -X POST "http://127.0.0.1:3001/api/team/agents/join-requests" \
  -H "content-type: application/json" \
  -d '{"displayName":"smoke-agent"}'
```

2. Poll the request with the `requestId` and `requestSecret` of the answer:

```bash
curl -sS "http://127.0.0.1:3001/api/team/agents/join-requests/<REQUEST_ID>?secret=<REQUEST_SECRET>"
```

3. Poll it again with a wrong secret.
4. Sign in as `owner+v1@example.com`, open `/admin/agents` and approve `smoke-agent`.
5. Poll the request again.
6. Ask to join as a second agent, load `/admin/agents` again, deny it there, and poll that request.

## Expected results

- The first poll returns `"status":"open"` and no actor.
- The wrong secret returns `404`.
- After the approval, the poll returns `"status":"approved"` with an `actorId`, and the agent is in the list on `/admin/agents`.
- The denied request returns `"status":"denied"` and no actor.
