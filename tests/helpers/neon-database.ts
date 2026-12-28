type ClaimableDbResponse = {
  connection_string?: string | null;
};

/** `NEON_TEST_DATABASE_URL`, or a new database from neon.new. */
export async function provisionNeonConnectionString(): Promise<string> {
  const explicit = process.env.NEON_TEST_DATABASE_URL;
  if (explicit && explicit.length > 0) return explicit;

  const response = await fetch("https://neon.new/api/v1/database", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ ref: "message-layer-neon-e2e" }),
  });
  if (!response.ok) {
    throw new Error(
      `failed to provision neon.new test database: HTTP ${response.status}`,
    );
  }
  const payload = (await response.json()) as ClaimableDbResponse;
  if (!payload.connection_string || payload.connection_string.length === 0) {
    throw new Error("neon.new did not return a pooled connection_string");
  }
  return payload.connection_string;
}
