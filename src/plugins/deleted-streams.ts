import { Option, Schema } from "effect";
import type { DomainEvent } from "../types.js";

const ChannelDeletedSchema = Schema.Struct({
  kind: Schema.Literal("channel.deleted"),
  channelId: Schema.String,
  threadIds: Schema.Array(Schema.String),
});

const OrgDeletedSchema = Schema.Struct({
  kind: Schema.Literal("org.deleted"),
  channelIds: Schema.Array(Schema.String),
  threadIds: Schema.Array(Schema.String),
});

const decodeDeleted = Schema.decodeUnknownOption(
  Schema.Union([ChannelDeletedSchema, OrgDeletedSchema]),
);

/** The channels and threads that an audit event says were deleted. Empty for other events. */
export const deletedStreams = (event: DomainEvent): readonly string[] => {
  const deleted = decodeDeleted(event.payload);

  if (Option.isNone(deleted)) {
    return [];
  }

  const { value } = deleted;

  return value.kind === "org.deleted"
    ? [...value.channelIds, ...value.threadIds]
    : [value.channelId, ...value.threadIds];
};
