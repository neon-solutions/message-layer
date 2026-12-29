import { createServer } from "node:http";
import type { RequestListener } from "node:http";
import type { AddressInfo } from "node:net";
import { describe, expect, test } from "vitest";
import { MessageLayerClient } from "../../src/sdk/index.js";

const withStub = async (
  handle: RequestListener,
  use: (baseUrl: string) => Promise<void>,
): Promise<void> => {
  const stub = createServer(handle);
  await new Promise<void>((resolve) => stub.listen(0, "127.0.0.1", resolve));

  try {
    await use(`http://127.0.0.1:${(stub.address() as AddressInfo).port}`);
  } finally {
    stub.closeAllConnections();
    stub.close();
  }
};

const nobody = "http://127.0.0.1:1";

describe("requests of the promises of the SDK", () => {
  test("a fetch option gets the address as it was given, and no request after an abort", async () => {
    const seen: unknown[] = [];

    const client = new MessageLayerClient({
      baseUrl: "",
      principal: { actorId: "a", orgId: "o", scopes: [], provider: "test" },
      fetch: async (input, init) => {
        seen.push([input, init?.method, typeof init?.body, init?.headers instanceof Headers]);

        return Response.json({ channelId: "ch" });
      },
    });

    await expect(client.createChannel("general")).resolves.toEqual({ channelId: "ch" });
    await expect(
      client.waitForPermissionResolution("pr", { signal: AbortSignal.abort() }),
    ).rejects.toThrow("waitForPermissionResolution aborted");
    expect(seen).toEqual([["/v1/channels", "POST", "string", true]]);
  });
});

describe("what the promises of the SDK reject with", () => {
  test("the error of fetch, when there is no response", async () => {
    const client = new MessageLayerClient({ baseUrl: nobody });

    await expect(client.listChannels()).rejects.toThrow(new TypeError("fetch failed"));
    await expect(client.waitForPermissionResolution("pr")).rejects.toThrow("fetch failed");

    // `fetch` rejects with the reason of an aborted signal, which can be any value.
    const reason = { type: "navigation" };

    await expect(
      new MessageLayerClient({
        baseUrl: nobody,
        fetch: (input, init) => fetch(input, { ...init, signal: AbortSignal.abort(reason) }),
      }).listChannels(),
    ).rejects.toBe(reason);
  });

  test("the error of JSON.stringify, for a body that is no JSON", async () => {
    const payload: Record<string, unknown> = {};
    payload.self = payload;

    await expect(
      new MessageLayerClient({ baseUrl: nobody }).editMessage("msg", [
        { type: "text", payload: payload as { text: string } },
      ]),
    ).rejects.toThrow(/^Converting circular structure to JSON/u);
  });

  test("an error for an answer that is cut off, and one that names the missing fields", async () => {
    await withStub(
      (request, response) => {
        if (request.url === "/v1/channels") {
          response.writeHead(200, { "content-length": "100" });
          response.write("{", () => response.destroy());
        } else {
          response.end();
        }
      },
      async (baseUrl) => {
        const client = new MessageLayerClient({ baseUrl });

        await expect(client.listChannels()).rejects.toThrow("terminated");
        await expect(client.listMembers()).rejects.toThrow(
          /unexpected response shape from \/v1\/members: members/u,
        );
      },
    );
  });
});
