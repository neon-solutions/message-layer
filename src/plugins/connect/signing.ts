import {
  createHash,
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  sign,
  verify,
} from "node:crypto";
import type { KeyObject } from "node:crypto";
import { Result } from "effect";

const PROTOCOL = "message-layer-connect:v1";

export const MAX_CLOCK_SKEW_SECONDS = 300;

export type ConnectKeyPair = {
  readonly privateKey: string;
  readonly publicKey: string;
};

export type DeliveryClaims = {
  readonly connectionId: string;
  readonly recipientPublicKey: string;
  readonly timestamp: string;
  readonly digest: string;
};

const encodePublicKey = (key: KeyObject): string =>
  key.export({ format: "der", type: "spki" }).toString("base64url");

const parseKey = (label: string, read: () => KeyObject): KeyObject => {
  const key = Result.try(read);

  // The parse error is dropped because it could quote the private key.
  if (Result.isFailure(key) || key.success.asymmetricKeyType !== "ed25519") {
    throw new Error(`connect: ${label} is not a key from generateConnectKeyPair()`);
  }

  return key.success;
};

/** Creates one instance's key pair. Give `publicKey` to the peer and keep `privateKey` secret. */
export const generateConnectKeyPair = (): ConnectKeyPair => {
  // oxlint-disable-next-line node/no-sync -- Ed25519 generation takes well under a millisecond.
  const pair = generateKeyPairSync("ed25519");

  return {
    privateKey: pair.privateKey.export({ format: "der", type: "pkcs8" }).toString("base64url"),
    publicKey: encodePublicKey(pair.publicKey),
  };
};

export const readPrivateKey = (value: string): KeyObject =>
  parseKey("privateKey", () =>
    createPrivateKey({ key: Buffer.from(value, "base64url"), format: "der", type: "pkcs8" }),
  );

export const readPublicKey = (value: string, label: string): KeyObject =>
  parseKey(label, () =>
    createPublicKey({ key: Buffer.from(value, "base64url"), format: "der", type: "spki" }),
  );

export const publicKeyOf = (privateKey: KeyObject): string =>
  encodePublicKey(createPublicKey(privateKey));

export const digestOf = (body: Uint8Array): string =>
  createHash("sha256").update(body).digest("base64url");

const signingInput = (claims: DeliveryClaims): Buffer =>
  Buffer.from(
    [
      PROTOCOL,
      claims.connectionId,
      claims.recipientPublicKey,
      claims.timestamp,
      claims.digest,
    ].join("\n"),
  );

export const signDelivery = (claims: DeliveryClaims, privateKey: KeyObject): string =>
  sign(null, signingInput(claims), privateKey).toString("base64url");

export const verifyDelivery = (
  claims: DeliveryClaims,
  signature: string,
  senderPublicKey: KeyObject,
): boolean => {
  const skew = Math.abs(Date.now() / 1000 - Number(claims.timestamp));

  return (
    skew <= MAX_CLOCK_SKEW_SECONDS &&
    verify(null, signingInput(claims), senderPublicKey, Buffer.from(signature, "base64url"))
  );
};
