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

describe("what the promises of the SDK reject with", () => {
  test("the error of fetch, when there is no response", async () => {
    const client = new MessageLayerClient({ baseUrl: nobody });

    await expect(client.listChannels()).rejects.toThrow(new TypeError("fetch failed"));
    await expect(client.waitForPermissionResolution("pr")).rejects.toThrow("fetch failed");

    const custom = new MessageLayerClient({
      baseUrl: nobody,
      fetch: () => Promise.reject("offline"),
    });
    await expect(custom.listChannels()).rejects.toMatchObject({ cause: "offline" });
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
