import { createServer } from "node:http";
import type { AddressInfo } from "node:net";

export type ChatServer = {
  baseUrl: string;
  /** The text of the last message of each request. */
  prompts: string[];
  close: () => Promise<void>;
};

const textOf = (content: string | { text?: string }[]): string =>
  typeof content === "string" ? content : content.map((part) => part.text ?? "").join("");

/** An OpenAI-compatible `/v1/chat/completions` over real HTTP that streams what `answer` returns, or refuses the key. */
export async function startChatServer(answer: (prompt: string) => string | null): Promise<ChatServer> {
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const { messages, model } = JSON.parse(Buffer.concat(chunks).toString()) as {
      model: string;
      messages: { content: string | { text?: string }[] }[];
    };
    const prompt = textOf(messages.at(-1)?.content ?? "");
    self.prompts.push(prompt);
    const content = answer(prompt);
    if (content === null) {
      res.writeHead(401, { "content-type": "application/json" }).end(`{"error":{"message":"Incorrect API key"}}`);
      return;
    }
    const event = (delta: object, finish: string | null) =>
      `data: ${JSON.stringify({
        id: "answer",
        object: "chat.completion.chunk",
        created: 1,
        model,
        choices: [{ index: 0, delta, finish_reason: finish }],
      })}\n\n`;
    res
      .writeHead(200, { "content-type": "text/event-stream" })
      .end(`${event({ role: "assistant", content }, null)}${event({}, "stop")}data: [DONE]\n\n`);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));

  const self: ChatServer = {
    baseUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1`,
    prompts: [],
    close: async () => {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    },
  };
  return self;
}
