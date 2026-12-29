/**
 * This is the watermark and duplicate-target contract of unread-query-privacy, checked after
 * each write through MessageLayer.queryMessages and getUnreadSummary.
 *
 * ```ts
 * await service.updateCursor(reader, channel, 1, 0)
 * await service.editMessage(author, first, parts) // → still message 1, edit at position 2
 * await service.queryMessages(reader, { unread: "seen" }) // → no messages
 * await service.getUnreadSummary(reader, { unread: "ack" }) // → one unread, latestSeq 1
 * ```
 *
 * An edit can change who a message targets without changing its position. The model keeps
 * append positions, even when a change takes the next event position. The two cursors on each
 * channel select the surviving messages strictly above them. A second mention adds no row.
 *
 * Compare positions within each channel, since timestamps can tie across channels. The existing
 * pagination and membership tests cover global order and changes to which streams are readable.
 * A cursor update must publish the same two positions to the subscriber on that channel.
 */
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import type { Observation } from "@tanstack/oracles";
import { Predicate } from "effect";
import type { Arbitrary } from "fast-check";
import { array, boolean, constant, constantFrom, nat, oneof, record } from "fast-check";
import { afterAll, describe } from "vitest";
import type { JsonValue, MessagePart, Principal } from "../../src/types.js";
import { bootstrapOrg, createServiceHarness, principalFor } from "../helpers/harness.js";

const LAW = "ml-unread-watermarks";
const channels = [0, 1] as const;
const watermarks = ["seen", "ack"] as const;

type Action =
  | { kind: "post" | "edit"; target: boolean }
  | { kind: "redact" }
  | { kind: "cursor"; seen: number; ack: number };

type Step = Action & { channel: 0 | 1; filter?: (0 | 1)[] };

type History = { targeted: boolean; steps: Step[] };

const channel = constantFrom(...channels);

const step: Arbitrary<Step> = oneof(
  { weight: 3, arbitrary: record({ channel, kind: constant("post" as const), target: boolean() }) },
  record({ channel, kind: constant("edit" as const), target: boolean() }),
  record({ channel, kind: constant("redact" as const) }),
  record({
    channel,
    kind: constant("cursor" as const),
    seen: nat(6),
    ack: nat(6),
    filter: array(channel, { maxLength: 3 }),
  }, { requiredKeys: ["channel", "kind", "seen", "ack"] }),
);

const arbitrary: Arbitrary<History> = record({
  targeted: boolean(),
  steps: array(step, { minLength: 1, maxLength: 12 }),
});

type Stream = {
  position: number;
  messages: { seq: number; target: boolean }[];
  seen: number;
  ack: number;
};

const empty = (): Stream => ({ position: 0, messages: [], seen: 0, ack: 0 });

// Changes address the most recent surviving message. Until the first post there is no edit target.
const apply = (stream: Stream, action: Action) => {
  const last = stream.messages.at(-1);

  if (action.kind === "cursor") {
    stream.seen = action.seen;
    stream.ack = action.ack;
  } else if (action.kind === "post") {
    stream.position += 1;
    stream.messages.push({ seq: stream.position, target: action.target });
  } else if (last !== undefined) {
    stream.position += 1;

    if (action.kind === "redact") {
      stream.messages.pop();
    } else {
      last.target = action.target;
    }
  }
};

const model = ({ steps, targeted }: History) => {
  const streams = [empty(), empty()] as const;

  return steps.flatMap((action) => {
    apply(streams[action.channel], action);

    return watermarks.map((unread) => {
      const messages = channels.map((index) => {
        if (action.filter !== undefined && !action.filter.includes(index)) {
          return [];
        }

        const stream = streams[index];

        return stream.messages
          .filter(({ seq, target }) => seq > stream[unread] && (!targeted || target))
          .map(({ seq }) => seq);
      });

      const summary = messages.flatMap((seqs, index) => {
        const latestSeq = seqs.at(-1);

        return latestSeq === undefined
          ? []
          : [{ index, cursorSeq: streams[index][unread], unreadCount: seqs.length, latestSeq }];
      });

      return {
        unread,
        messages,
        validRows: true,
        summary,
        totalStreams: summary.length,
        totalUnread: messages.flat().length,
      };
    });
  });
};

let opened: ReturnType<typeof createServiceHarness> | undefined = undefined;

const parts = (reader: Principal, index: number, target: boolean): MessagePart[] => {
  const mention: MessagePart = { type: "mention", payload: { actorId: reader.actorId } };

  const text: MessagePart = { type: "text", payload: { text: String(index) } };

  return target ? [text, mention, mention] : [text];
};

type View = ReturnType<typeof model>[number];

type Observe = (name: string, value: View | string | JsonValue[]) => void;

const drive = async ({ steps, targeted }: History, observe: Observe) => {
  opened ??= createServiceHarness();

  const { service, bus } = await opened;
  const { admin, orgId } = await bootstrapOrg(service);
  const reader = await principalFor(service, orgId, "reader");

  const ids = await Promise.all(
    channels.map(async (index) => service.createChannel(admin, String(index), "public")),
  );

  const updateCursor = async (action: Extract<Step, { kind: "cursor" }>, streamId: string) => {
    const stop = bus.subscribe(({ payload }) => {
      observe("cursor", [action.channel, payload.lastSeenSeq, payload.lastAckSeq]);
    }, { orgId, streamId, types: ["cursor.updated"] });

    try {
      await service.updateCursor(reader, streamId, action.seen, action.ack);
    } catch (error) {
      observe("view", `cursor update failed: ${String(error)}`);

      return;
    } finally {
      stop();
    }

    if (action.filter?.length === 0) {
      observe("reach", "empty stream selection");
    }

    if (action.seen !== action.ack) {
      observe("reach", "different watermarks");
    }
  };

  const posted: string[][] = [[], []];

  for (const [index, action] of steps.entries()) {
    const streamId = ids[action.channel];
    const stack = posted[action.channel];
    const last = stack.at(-1);

    if (action.kind === "cursor") {
      await updateCursor(action, streamId);
    } else if (action.kind === "post") {
      const result = await service.appendMessage(admin, {
        streamId,
        streamType: "channel",
        parts: parts(reader, index, action.target),
        idempotencyKey: String(index),
      });

      stack.push(result.messageId);

      if (posted.every((messages) => messages.length > 0)) {
        observe("reach", "two populated channels");
      }
    } else if (last !== undefined && action.kind === "edit") {
      await service.editMessage(admin, last, parts(reader, index, action.target));

      if (targeted) {
        observe("reach", "edit with a target filter");
      }
    } else if (last !== undefined) {
      await service.redactMessage(admin, last);
      stack.pop();
      observe("reach", "redaction");
    }

    for (const unread of watermarks) {
      const options = {
        unread,
        targetActorId: targeted ? reader.actorId : undefined,
        streamIds: action.filter?.map((channelIndex) => ids[channelIndex]),
      };

      const queried = await service.queryMessages(reader, options);
      const result = await service.getUnreadSummary(reader, options);

      observe("view", {
        unread: result.unread,
        validRows: queried.messages.every((row) =>
          ids.includes(row.streamId) && row.channelId === row.streamId &&
          row.streamType === "channel" && !row.redacted && row.redactedAt === null,
        ),
        messages: ids.map((id) =>
          queried.messages
            .filter((message) => message.streamId === id)
            .map((message) => message.streamSeq)
            .toSorted((a, b) => a - b),
        ),
        summary: result.streams
          .map((row) => ({
            index: ids.indexOf(row.streamId),
            cursorSeq: row.cursorSeq,
            latestSeq: row.latestSeq,
            unreadCount: row.unreadCount,
          }))
          .toSorted((a, b) => a.index - b.index),
        totalUnread: result.totalUnread,
        totalStreams: result.totalStreams,
      });
    }
  }
};

const constructed = [
  {
    name: "a stream filter can select no channels or the same channel twice",
    enters: ["empty stream selection"],
    build: (): History => ({
      targeted: false,
      steps: [
        { channel: 0, kind: "post", target: false },
        { channel: 1, kind: "post", target: true },
        { channel: 0, kind: "cursor", seen: 1, ack: 0, filter: [] },
        { channel: 0, kind: "cursor", seen: 1, ack: 0, filter: [0, 0] },
        { channel: 1, kind: "cursor", seen: 1, ack: 0, filter: [1, 0] },
      ],
    }),
  },
  {
    name: "a seen message gains and loses duplicate mentions before acknowledgement",
    enters: ["different watermarks", "edit with a target filter"],
    build: (): History => ({
      targeted: true,
      steps: [
        { channel: 0, kind: "post", target: false },
        { channel: 0, kind: "cursor", seen: 1, ack: 0 },
        { channel: 0, kind: "edit", target: true },
        { channel: 0, kind: "edit", target: false },
        { channel: 0, kind: "edit", target: true },
        { channel: 0, kind: "cursor", seen: 1, ack: 1 },
      ],
    }),
  },
  {
    name: "redaction and a new append straddle a cursor on one channel",
    enters: ["two populated channels", "redaction"],
    build: (): History => ({
      targeted: false,
      steps: [
        { channel: 0, kind: "post", target: true },
        { channel: 1, kind: "post", target: false },
        { channel: 0, kind: "cursor", seen: 1, ack: 0 },
        { channel: 0, kind: "post", target: false },
        { channel: 0, kind: "redact" },
        { channel: 0, kind: "post", target: true },
        { channel: 0, kind: "cursor", seen: 3, ack: 1 },
        { channel: 1, kind: "cursor", seen: 1, ack: 1 },
        { channel: 0, kind: "cursor", seen: 4, ack: 4 },
      ],
    }),
  },
];

describe("unread watermarks", () => {
  afterAll(async () => {
    const harness = await opened;

    await harness?.service.dispose();
    await harness?.close();
  });

  oracleProperty({
    id: LAW,
    law: {
      statement:
        "A cursor update publishes the seen and ack positions. Queries and summaries count each matching unredacted message once above the selected watermark, at its original append position.",
      authority:
        "docs/spec/http-api.md (GET /v1/messages, GET /v1/unread, edit and redact), docs/spec/concepts.md (Ordering guarantees), docs/spec/events.md (cursor.updated)",
      limits: "Two readable public channels, one reader, text and mentions, one page, no cross-channel order.",
    },
    owns: [
      "src/core/messages-query-sql.ts#watermarkColumn",
      "src/core/messages-query-sql.ts#buildWhereClauses",
      "src/core/messages-query.ts#queryMessagesOp",
      "src/core/messages-query.ts#getUnreadSummaryOp",
      "src/core/messages-read.ts#updateCursorOp",
    ],
    histories: {
      arbitrary,
      runs: 25,
      fixedSeeds: [7, 2026],
      states: constructed.flatMap(({ enters }) => enters),
      constructed,
      bases: 1,
    },
    model,
    driver: drive,
    check: ({ steps }, trace, expected) => {
      const moves = steps.flatMap((action) =>
        action.kind === "cursor" ? [[action.channel, action.seen, action.ack]] : [],
      );

      const published = trace.filter((item) => item.checkpoint === "cursor").map((item) => item.value);
      const views = trace.filter((item) => item.checkpoint === "view").map((item) => item.value);

      return differs("views", LAW, views, expected) ?? differs("cursor", LAW, published, moves) ?? pass;
    },
    calibrations: [
      {
        name: "rejects treating a seen edit as a new unread message",
        law: LAW,
        history: { constructed: "a seen message gains and loses duplicate mentions before acknowledgement" },
        corrupt: (trace: readonly Observation[]) => {
          const views = trace.filter((item) => item.checkpoint === "view");

          return trace.map((item) =>
            item === views[4] && Predicate.isObject(item.value)
              ? { ...item, value: { ...item.value, messages: [[1], []] } }
              : item,
          );
        },
      },
    ],
  });
});
