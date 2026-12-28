import { sanitizeDispositionFilename } from "../core/utils.js";

/** They reverse the characters after them, so `x\u202Efdp.exe` would look like a PDF. */
const DIRECTION_OVERRIDES = /[\u202A-\u202E\u2066-\u2069]/gu;

const encodeExtendedValue = (value: string): string =>
  encodeURIComponent(value).replaceAll(
    /['()*]/gu,
    (char) => `%${Buffer.from(char).toString("hex").toUpperCase()}`,
  );

/**
 * A header holds Latin-1 only, so a name with other characters comes a second time as `filename*`
 * (RFC 6266), which clients prefer.
 */
export const contentDisposition = (filename: string): string => {
  const name = sanitizeDispositionFilename(filename).replaceAll(DIRECTION_OVERRIDES, "_");
  const latin1 = name.replaceAll(/[^\u0020-\u00FF]/gu, "_");
  const disposition = `attachment; filename="${latin1}"`;

  return latin1 === name
    ? disposition
    : `${disposition}; filename*=UTF-8''${encodeExtendedValue(name)}`;
};

/**
 * An artifact's type is any text its uploader chose, and not every text fits into a header. The
 * runtime drops whitespace around a header's value, so a line break is fine there.
 */
export const servableContentType = (contentType: string): string => {
  const unservable = contentType
    .replace(/^[\t\n\r ]+/u, "")
    .replace(/^[\t\u0020-\u007E\u0080-\u00FF]+/u, "");

  return /^[\t\n\r ]*$/u.test(unservable) ? contentType : "application/octet-stream";
};
