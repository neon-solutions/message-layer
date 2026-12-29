import { join } from "node:path";
import Database from "better-sqlite3";
import { betterAuth } from "better-auth";
import { organization } from "better-auth/plugins";
import { env } from "@/lib/env";
import { createInvite, TEAM_CLIENT_DATA_DIR } from "@/lib/app-db";

const authDb = new Database(join(TEAM_CLIENT_DATA_DIR, "better-auth.db"));

// Local dev + smoke tests reach the app on both `localhost:3001` and
// `127.0.0.1:3001`. Better Auth defaults to rejecting any origin that does
// not match `baseURL` exactly (403 "Invalid origin"). Adding both here
// preserves the CSRF check while accommodating the documented workflow.
const trustedOrigins = [
  env.BETTER_AUTH_URL,
  env.NEXT_PUBLIC_APP_URL,
  "http://localhost:3001",
  "http://127.0.0.1:3001",
];

export const auth = betterAuth({
  secret: env.BETTER_AUTH_SECRET,
  baseURL: env.BETTER_AUTH_URL,
  trustedOrigins: Array.from(new Set(trustedOrigins)),
  database: authDb,
  emailAndPassword: {
    enabled: true,
  },
  plugins: [
    organization({
      async sendInvitationEmail(data) {
        const url = new URL(`${env.NEXT_PUBLIC_APP_URL}/invite/accept`);
        url.searchParams.set("invitationId", data.id);
        createInvite({
          token: data.id,
          email: data.email,
          role: "member",
          inviterUserId: data.inviter.user.id,
          createdAt: new Date().toISOString(),
        });
        console.log(`invite created for ${data.email}: ${url.toString()}`);
      },
    }),
  ],
});
