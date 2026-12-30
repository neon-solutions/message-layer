import { Predicate } from "effect";
import type { JsonValue, NotificationLevel } from "./schemas.js";

type EventPayload = Readonly<Record<string, JsonValue | undefined>>;

/**
 * The actors an event is about: whom a message mentions, who owns the commands it calls. Events of
 * a message name them all in `targetActorIds`, a mention or a command names its own.
 */
export const addressedActors = (payload: EventPayload): readonly string[] => {
  const { targetActorIds, mentionedActorId, ownerActorId } = payload;
  const targets: readonly JsonValue[] = Array.isArray(targetActorIds) ? targetActorIds : [];

  return [...targets, mentionedActorId, ownerActorId].filter((id) => Predicate.isString(id));
};

export const matchesLevel = (
  level: NotificationLevel,
  payload: EventPayload,
  actorId: string,
): boolean =>
  level === "all" || (level === "mentions" && addressedActors(payload).includes(actorId));
