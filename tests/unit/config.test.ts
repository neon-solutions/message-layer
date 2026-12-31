import { describe, expect, test } from "vitest";
import { defaultServerConfig, parseServerConfig } from "../../src/config.js";

describe("config", () => {
  test("defaults to pglite at port 3000", () => {
    const cfg = defaultServerConfig({});
    expect(cfg).toMatchObject({
      port: 3000,
      storage: { adapter: "pglite", path: "memory://server" },
      artifacts: { kind: "local-fs", basePath: "./.data/artifacts" },
      plugins: [],
    });
    expect(cfg.artifacts.maxBytes).toBeGreaterThan(0);
  });

  test("ARTIFACTS_STORAGE=memory switches to in-memory blob storage", () => {
    const cfg = parseServerConfig({
      ARTIFACTS_STORAGE: "memory",
      ARTIFACTS_MAX_BYTES: "1024",
    });
    expect(cfg.artifacts.kind).toBe("memory");
    expect(cfg.artifacts.maxBytes).toBe(1024);
  });

  test("AUDIT_OTLP_URL adds a sink, also next to MESSAGE_LAYER_CONFIG", () => {
    const env = { AUDIT_OTLP_URL: "https://example.com/v1/logs" };

    for (const extra of [{}, { MESSAGE_LAYER_CONFIG: "{}" }]) {
      expect(parseServerConfig({ ...env, ...extra }).audit?.sinks).toMatchObject([{ name: "otlp" }]);
    }

    expect(parseServerConfig({ AUDIT_OTLP_URL: "" }).audit).toEqual({ sinks: [] });
  });

  test("says that AUDIT_OTLP_URL is wrong, without repeating its password", () => {
    for (const url of ["collector:4318", "https://me:s3cret@example.com/v1/logs"]) {
      expect(() => parseServerConfig({ AUDIT_OTLP_URL: url })).toThrow(
        /^AUDIT_OTLP_URL has to be an http\(s\) address (?!.*s3cret)/u,
      );
    }
  });

  test("does not repeat AUDIT_OTLP_HEADERS that it cannot read", () => {
    for (const headers of ["s3cret", "authorization=s3cret%"]) {
      expect(() =>
        parseServerConfig({
          AUDIT_OTLP_URL: "https://example.com/v1/logs",
          AUDIT_OTLP_HEADERS: headers,
        }),
      ).toThrow(/^AUDIT_OTLP_HEADERS has to look like (?!.*s3cret)/u);
    }
  });

  test("rejects unsupported ARTIFACTS_STORAGE", () => {
    expect(() => parseServerConfig({ ARTIFACTS_STORAGE: "gcs" })).toThrow(
      /unsupported ARTIFACTS_STORAGE/,
    );
  });

  test("parses PLUGINS env shorthand into objects", () => {
    const cfg = parseServerConfig({ PLUGINS: "request-logging,health-meta" });
    expect(cfg.plugins).toEqual([
      { name: "request-logging" },
      { name: "health-meta" },
    ]);
  });

  test("parses MESSAGE_LAYER_CONFIG JSON and merges with env defaults", () => {
    const cfg = parseServerConfig({
      MESSAGE_LAYER_CONFIG: JSON.stringify({
        port: 4123,
        storage: { adapter: "pglite", path: "memory://explicit" },
        plugins: [{ name: "request-logging", options: { prefix: "X" } }],
      }),
    });
    expect(cfg.port).toBe(4123);
    expect(cfg.storage.path).toBe("memory://explicit");
    expect(cfg.plugins).toEqual([
      { name: "request-logging", options: { prefix: "X" } },
    ]);
  });

  test("rejects unsupported storage adapters", () => {
    expect(() => parseServerConfig({ STORAGE_ADAPTER: "sqlite" })).toThrow(
      /unsupported STORAGE_ADAPTER/,
    );
    expect(() =>
      parseServerConfig({
        MESSAGE_LAYER_CONFIG: JSON.stringify({
          storage: { adapter: "sqlite", path: "x" },
        }),
      }),
    ).toThrow(/unsupported storage.adapter/);
  });

  test("supports postgres adapter with explicit connection string", () => {
    const cfg = parseServerConfig({
      STORAGE_ADAPTER: "postgres",
      STORAGE_PATH: "postgresql://user:pass@localhost:5432/db",
    });
    expect(cfg.storage).toEqual({
      adapter: "postgres",
      path: "postgresql://user:pass@localhost:5432/db",
    });
  });

  test("rejects postgres adapter without explicit connection string", () => {
    expect(() => parseServerConfig({ STORAGE_ADAPTER: "postgres" })).toThrow(
      /postgres adapter requires storage.path to be a Postgres connection string/,
    );
  });

  test("malformed MESSAGE_LAYER_CONFIG is a clear error", () => {
    expect(() =>
      parseServerConfig({ MESSAGE_LAYER_CONFIG: "not-json" }),
    ).toThrow(/not valid JSON/);
  });

  test.each([
    { config: { plugin: ["api-key-header-auth"] }, key: "plugin" },
    { config: { storage: { adaptor: "postgres" } }, key: "storage.adaptor" },
    { config: { artifacts: { path: "./files" } }, key: "artifacts.path" },
    { config: { plugins: [{ name: "websocket", option: { path: "/ws" } }] }, key: "option" },
  ])("MESSAGE_LAYER_CONFIG with the unknown key $key is an error that names it", ({ config, key }) => {
    expect(() => parseServerConfig({ MESSAGE_LAYER_CONFIG: JSON.stringify(config) })).toThrow(
      new RegExp(`MESSAGE_LAYER_CONFIG is invalid: .*${key}`, "u"),
    );
  });
});
