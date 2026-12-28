import { Option, Schema } from "effect";
import type { DomainEvent } from "../types.js";

const ChannelDeletedSchema = Schema.Struct({
  kind: Schema.Literal("channel.deleted"),
  channelId: Schema.String,
  threadIds: Schema.Array(Schema.String),
});

/** The channel that an audit event says was deleted, and its threads. Empty for other events. */
export const deletedStreams = (event: DomainEvent): readonly string[] => {
  const deleted = Schema.decodeUnknownOption(ChannelDeletedSchema)(event.payload);

  return Option.isSome(deleted) ? [deleted.value.channelId, ...deleted.value.threadIds] : [];
};
