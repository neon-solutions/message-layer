import { randomUUID } from "node:crypto";
import { Predicate, Result } from "effect";
import type { PluginRuntimeContext } from "../../plugins.js";
import type { DomainEvent } from "../../types.js";
import { decodeSqlRows } from "../sql-decode.js";
import {
  decryptToken,
  deriveEncryptionKey,
  extractTelegramResult,
  runTelegramStep,
  telegramCall,
} from "./crypto-api.js";
import {
  ActiveTelegramSetupRowSchema,
  MessagePartRowSchema,
  TelegramSendMessageResultSchema,
  composeTelegramText,
} from "./schemas.js";
import type { ActiveTelegramSetupRow } from "./schemas.js";

type OutboundDeliveryParams = {
  readonly setup: ActiveTelegramSetupRow;
  readonly event: DomainEvent;
  readonly messageId: string;
  readonly text: string;
  readonly encryptionKey: Buffer;
  readonly telegramApiBaseUrl: string;
  readonly requestTimeoutMs: number;
};

const dispatchOutboundTelegramMessage = async (
  ctx: PluginRuntimeContext,
  params: OutboundDeliveryParams,
  boundChatId: string,
): Promise<void> => {
  const { setup } = params;

  const outcome = await runTelegramStep(async () => {
    const token = decryptToken(setup.bot_token_encrypted, params.encryptionKey);

    const responsePayload = await telegramCall({
      apiBaseUrl: params.telegramApiBaseUrl,
      token,
      method: "sendMessage",
      payload: { chat_id: boundChatId, text: params.text },
      timeoutMs: params.requestTimeoutMs,
    });

    const sent = extractTelegramResult(
      responsePayload,
      TelegramSendMessageResultSchema,
      "sendMessage",
    );

    await ctx.db.query(
      `UPDATE telegram_bridge_outbound_deliveries
         SET telegram_message_id=?, attempt_count=attempt_count+1, status='sent', last_error=NULL, updated_at=?
       WHERE setup_id=? AND source_message_id=?`,
      [String(sent.message_id), new Date().toISOString(), setup.id, params.messageId],
    );
  });

  if (Result.isFailure(outcome)) {
    const reason = outcome.failure.message;

    await ctx.db.query(
      `UPDATE telegram_bridge_outbound_deliveries
         SET attempt_count=attempt_count+1, status='failed', last_error=?, updated_at=?
       WHERE setup_id=? AND source_message_id=?`,
      [reason, new Date().toISOString(), setup.id, params.messageId],
    );
    await ctx.db.query(
      "UPDATE telegram_bridge_setups SET last_error=?, updated_at=? WHERE id=?",
      [reason, new Date().toISOString(), setup.id],
    );
  }
};

const deliverToSingleSetup = async (
  ctx: PluginRuntimeContext,
  params: OutboundDeliveryParams,
): Promise<void> => {
  const { setup } = params;

  const now = new Date().toISOString();

  const reserved = await ctx.db.query(
    `INSERT INTO telegram_bridge_outbound_deliveries(
       id,setup_id,source_message_id,telegram_chat_id,telegram_message_id,attempt_count,last_error,status,created_at,updated_at
     ) VALUES (?,?,?,?,?,?,?,?,?,?)
     ON CONFLICT (setup_id, source_message_id) DO NOTHING
     RETURNING id`,
    [
      randomUUID().replaceAll("-", ""),
      setup.id,
      params.messageId,
      setup.bound_chat_id,
      null,
      0,
      null,
      "failed",
      now,
      now,
    ],
  );

  if (reserved.rows.length === 0) {
    return;
  }

  await dispatchOutboundTelegramMessage(ctx, params, setup.bound_chat_id);
};

const keepNotified = async (
  ctx: PluginRuntimeContext,
  event: DomainEvent,
  setups: readonly ActiveTelegramSetupRow[],
): Promise<readonly ActiveTelegramSetupRow[]> => {
  if (setups.length === 0) {
    return [];
  }

  const notified = await ctx.service.listNotifiedActors(event, {
    actorIds: setups.map((setup) => setup.human_actor_id),
  });

  return setups.filter((setup) => notified.includes(setup.human_actor_id));
};

export const deliverOutboundTelegramEvent = async (
  event: DomainEvent,
  ctx: PluginRuntimeContext,
  opts: {
    readonly webhookSecretSigningKey: string | undefined;
    readonly telegramApiBaseUrl: string;
    readonly requestTimeoutMs: number;
  },
): Promise<void> => {
  if (event.type !== "message.appended") {
    return;
  }

  const messageId = Predicate.isString(event.payload.messageId) ? event.payload.messageId : null;
  const authorActorId = Predicate.isString(event.payload.actorId) ? event.payload.actorId : null;
  const channelId = event.streamId;

  if (messageId === null || authorActorId === null || channelId === null) {
    return;
  }

  const res = await ctx.db.query(
    `SELECT id,org_id,human_actor_id,channel_id,bot_token_encrypted,bot_id,bot_username,status,bound_chat_id,
            bound_chat_type,auto_bind_on_first_message,webhook_secret_salt,last_error,created_at,updated_at,disabled_at
       FROM telegram_bridge_setups
      WHERE org_id=? AND channel_id=? AND status='active' AND bound_chat_id IS NOT NULL`,
    [event.orgId, channelId],
  );

  const setups = await keepNotified(
    ctx,
    event,
    decodeSqlRows(ActiveTelegramSetupRowSchema, res.rows, "telegram_bridge_setups").filter(
      (setup) => setup.human_actor_id !== authorActorId,
    ),
  );

  if (setups.length === 0) {
    return;
  }

  const signingKey = opts.webhookSecretSigningKey ?? ctx.env.TELEGRAM_WEBHOOK_SECRET_KEY;

  if (signingKey === undefined || signingKey.length === 0) {
    ctx.logger("[telegram-bridge] missing TELEGRAM_WEBHOOK_SECRET_KEY; skipping outbound delivery");

    return;
  }

  const encryptionKey = deriveEncryptionKey(signingKey);

  const partsRes = await ctx.db.query(
    "SELECT part_type,payload_json FROM message_parts WHERE message_id=? ORDER BY part_index ASC",
    [messageId],
  );

  const parts = decodeSqlRows(MessagePartRowSchema, partsRes.rows, "message_parts");
  const text = composeTelegramText(parts);

  await Promise.allSettled(
    setups.map(async (setup) =>
      deliverToSingleSetup(ctx, {
        setup,
        event,
        messageId,
        text,
        encryptionKey,
        telegramApiBaseUrl: opts.telegramApiBaseUrl,
        requestTimeoutMs: opts.requestTimeoutMs,
      }),
    ),
  );
};
