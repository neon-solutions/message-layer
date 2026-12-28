import { Option, Predicate, Schema } from "effect";
import type { SqlDatabase } from "../../db.js";
import type { DomainEvent } from "../../types.js";
import {
  deleteDocumentsOfStreams,
  deleteMemoriesOfMessage,
  indexActors,
  indexChannels,
  indexMessages,
  indexThreadsOnMessages,
} from "./documents.js";

const ChannelDeletedSchema = Schema.Struct({
  kind: Schema.Literal("channel.deleted"),
  channelId: Schema.String,
  threadIds: Schema.Array(Schema.String),
});

const indexDeletedChannel = async (db: SqlDatabase, event: DomainEvent): Promise<void> => {
  const deleted = Schema.decodeUnknownOption(ChannelDeletedSchema)(event.payload);

  if (Option.isSome(deleted)) {
    const { channelId, threadIds } = deleted.value;

    await deleteDocumentsOfStreams(db, event.orgId, [channelId, ...threadIds]);
  }
};

/** Brings the documents of what an event is about up to date. */
export const indexEvent = async (db: SqlDatabase, event: DomainEvent): Promise<void> => {
  const { actorId, channelId, messageId } = event.payload;

  if (event.type === "audit.logged") {
    await indexDeletedChannel(db, event);
  } else if (event.type === "channel.created" && Predicate.isString(channelId)) {
    await indexChannels(db, { id: channelId });
  } else if (event.type === "thread.created" && Predicate.isString(event.payload.parentMessageId)) {
    await indexThreadsOnMessages(db, { id: event.payload.parentMessageId });
  } else if (event.type === "membership.updated" && Predicate.isString(actorId)) {
    await indexActors(db, { id: actorId });
  } else if (event.type === "message.appended" && Predicate.isString(messageId)) {
    await indexMessages(db, { id: messageId });
  } else if (
    (event.type === "message.edited" || event.type === "message.redacted") &&
    Predicate.isString(messageId)
  ) {
    await indexMessages(db, { id: messageId });
    await indexThreadsOnMessages(db, { id: messageId });
    await deleteMemoriesOfMessage(db, messageId);
  }
};
