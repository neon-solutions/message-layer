import type { PluginRuntimeContext } from "../plugins.js";
import type { Principal } from "../types.js";

/** Whether the principal's scopes or a grant for the whole org allow the capability. */
export const hasOrgCapability = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  capability: string,
): Promise<boolean> =>
  ctx.service.hasGrant({
    principal,
    capability,
    resourceType: "org",
    resourceId: principal.orgId,
  });

/** The same without scopes, for a plugin that counts grants only. */
export const hasOrgGrant = async (
  ctx: PluginRuntimeContext,
  principal: Principal,
  capability: string,
): Promise<boolean> => hasOrgCapability(ctx, { ...principal, scopes: [] }, capability);
