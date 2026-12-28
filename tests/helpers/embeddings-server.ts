import { createServer } from "node:http";
import type { AddressInfo } from "node:net";

const CONCEPTS = [
  ["car", "automobile", "vehicle"],
  ["dog", "puppy", "canine"],
  ["invoice", "bill", "payment"],
];

export const EMBEDDING_DIMENSIONS = CONCEPTS.length + 1;

/** Words of one concept point the same way. The last dimension keeps other texts off zero. */
const embed = (text: string): number[] => {
  const words = new Set(text.toLowerCase().split(/\W+/u));
  return [...CONCEPTS.map((concept) => (concept.some((word) => words.has(word)) ? 1 : 0)), 0.1];
};

export type EmbeddingsServer = {
  baseUrl: string;
  requests: { model: string; input: string[]; dimensions?: number; authorization: string | undefined }[];
  /** Answers instead of the server, for a request that it returns a response for. */
  intercept: (input: string[]) => { status: number; body: string } | undefined;
  close: () => Promise<void>;
};

/** An OpenAI-compatible `/v1/embeddings` over real HTTP, with vectors that a test can predict. */
export async function startEmbeddingsServer(): Promise<EmbeddingsServer> {
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const { dimensions, input, model } = JSON.parse(Buffer.concat(chunks).toString()) as {
      input: string[];
      model: string;
      dimensions?: number;
    };
    self.requests.push({ model, input, dimensions, authorization: req.headers.authorization });
    const { status, body } = self.intercept(input) ?? {
      status: req.url === "/v1/embeddings" ? 200 : 404,
      // Providers don't promise an order, only an index.
      body: JSON.stringify({
        data: input.map((text, index) => ({ index, embedding: embed(text) })).toReversed(),
      }),
    };
    res.writeHead(status, { "content-type": "application/json" }).end(body);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));

  const self: EmbeddingsServer = {
    baseUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1`,
    requests: [],
    intercept: () => undefined,
    close: async () => {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    },
  };
  return self;
}
