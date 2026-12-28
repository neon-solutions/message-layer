import type { SqlValue } from "../db.js";
import type { PluginRuntimeContext } from "../plugins.js";
import { NotFoundError, PermissionError } from "../types.js";
import type { Principal } from "../types.js";

export type Condition = { readonly sql: string; readonly params: readonly SqlValue[] };

/** For the plugins that search by `readableStreams`. */
export const READABLE_STREAMS_INDEXES = [
  `CREATE INDEX IF NOT EXISTS idx_channels_org ON channels(org_id)`,
  `CREATE INDEX IF NOT EXISTS idx_threads_org ON threads(org_id)`,
];

/** The same rule as `PrivacyService.assertStreamReadable`, as a query for the ids of the streams. */
export const readableStreams = ({ actorId, orgId }: Principal): Condition => {
  const joined = `(SELECT mem.channel_id FROM memberships mem
                    WHERE mem.org_id = ? AND mem.actor_id = ? AND mem.channel_id IS NOT NULL)`;

  return {
    sql: `SELECT c.id FROM channels c
           WHERE c.org_id = ? AND (c.visibility = 'public' OR c.id IN ${joined})
          UNION ALL
          SELECT t.id FROM threads t JOIN channels c ON c.id = t.channel_id
           WHERE t.org_id = ? AND ((t.visibility = 'public' AND c.visibility = 'public')
                                   OR t.channel_id IN ${joined})`,
    params: [orgId, orgId, actorId, orgId, orgId, actorId],
  };
};

export type StreamReader = (streamId: string, streamType: "channel" | "thread") => Promise<boolean>;

/** Tells what `principal` may read, and asks once per stream. */
export const createStreamReader = (
  { service }: PluginRuntimeContext,
  principal: Principal,
): StreamReader => {
  const answers = new Map<string, Promise<boolean>>();

  const ask: StreamReader = async (streamId, streamType) => {
    try {
      await service.assertCanReadStream(principal, streamId, streamType);

      return true;
    } catch (error) {
      if (error instanceof PermissionError || error instanceof NotFoundError) {
        return false;
      }

      throw error;
    }
  };

  return async (streamId, streamType) => {
    const answer = answers.get(streamId) ?? ask(streamId, streamType);

    answers.set(streamId, answer);

    return answer;
  };
};
