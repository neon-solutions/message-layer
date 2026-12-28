import { expect } from "vitest";

/** The TCP sockets this process has open, on either end. */
export const openSockets = (): number =>
  process.getActiveResourcesInfo().filter((resource) => resource === "TCPSocketWrap").length;

/** Resolves once this process has noticed that connections are gone. */
export const socketsToClose = async (count: number): Promise<void> => {
  await expect.poll(openSockets).toBeLessThanOrEqual(count);
};
