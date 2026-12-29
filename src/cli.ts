#!/usr/bin/env node
// By module, because the index also loads servers and clusters, a third of the start-up time.
import { runMain } from "@effect/platform-node/NodeRuntime";
import { layer as layerNodeServices } from "@effect/platform-node/NodeServices";
import { layerWebSocketConstructor } from "@effect/platform-node/NodeWS";
import { Effect, Runtime } from "effect";
import { FetchHttpClient } from "effect/http";
import { runCli } from "./cli/program.js";

// A reader such as `head` closes the pipe once it has enough.
process.stdout.on("error", (error: NodeJS.ErrnoException) => {
  if (error.code === "EPIPE") {
    process.exit(0);
  }

  throw error;
});

/** Exits only once a slow reader of a pipe has taken everything. */
const exitWhenWritten: Runtime.Teardown = (exit, onExit) => {
  Runtime.defaultTeardown(exit, (code) => {
    process.stdout.write("", () => {
      onExit(code);
    });
  });
};

runMain(
  Effect.provide(
    runCli,
    [layerNodeServices, FetchHttpClient.layer, layerWebSocketConstructor],
  ),
  { teardown: exitWhenWritten },
);
