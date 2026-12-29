#!/usr/bin/env node
import { NodeRuntime, NodeServices, NodeWS } from "@effect/platform-node";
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

NodeRuntime.runMain(
  Effect.provide(
    runCli,
    [NodeServices.layer, FetchHttpClient.layer, NodeWS.layerWebSocketConstructor],
  ),
  { teardown: exitWhenWritten },
);
