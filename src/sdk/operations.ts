import type { SdkTransport } from "./transport.js";
import {
  buildCommandOperations,
  buildGrantOperations,
  buildPermissionRequestOperations,
  buildRecordOperations,
} from "./client-governance.js";
import {
  buildMemoryOperations,
  buildSearchOperations,
  buildWebhookOperations,
} from "./client-plugins.js";
import { buildNotificationOperations } from "./client-notifications.js";
import { buildQueryOperations } from "./client-query.js";
import {
  buildChannelOperations,
  buildMessageOperations,
  buildOrgOperations,
} from "./client-streams.js";

/** Every HTTP operation. Both clients run these, each with its own error for a refused request. */
export const buildOperations = <E>(transport: SdkTransport<E>) => ({
  ...buildOrgOperations(transport),
  ...buildChannelOperations(transport),
  ...buildMessageOperations(transport),
  ...buildQueryOperations(transport),
  ...buildNotificationOperations(transport),
  ...buildGrantOperations(transport),
  ...buildPermissionRequestOperations(transport),
  ...buildCommandOperations(transport),
  ...buildRecordOperations(transport),
  ...buildMemoryOperations(transport),
  ...buildSearchOperations(transport),
  ...buildWebhookOperations(transport),
});

export type Operations<E> = ReturnType<typeof buildOperations<E>>;
