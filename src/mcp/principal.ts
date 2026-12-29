import { Cause, Context, Effect, ErrorReporter, Match, Schema } from "effect";
import type { MessageLayerDomainError } from "../core/errors.js";
import type { Principal } from "../core/schemas.js";

export class CurrentPrincipal extends Context.Service<CurrentPrincipal, Principal>()(
  "message-layer/mcp/principal/CurrentPrincipal",
) {}

const OptionalNullableString = Schema.String.pipe(Schema.NullOr, Schema.optional);

export class McpToolError extends Schema.TaggedError<
  McpToolError,
  { readonly brand: unique symbol }
>()("McpToolError", {
  code: Schema.Literals(["PERMISSION_DENIED", "NOT_FOUND", "VALIDATION", "INTERNAL"]),
  detail: Schema.String,
  capability: OptionalNullableString,
  resourceType: OptionalNullableString,
  resourceId: OptionalNullableString,
}) {}

export const mapDomainErrorToMcpToolError = (error: MessageLayerDomainError): McpToolError =>
  Match.value(error).pipe(
    Match.tag("PermissionDeniedError", (err) =>
      McpToolError.make({
        code: "PERMISSION_DENIED",
        detail: err.message,
        capability: err.capability,
        resourceType: err.resourceType,
        resourceId: err.resourceId,
      }),
    ),
    Match.tag("ResourceNotFoundError", (err) =>
      McpToolError.make({
        code: "NOT_FOUND",
        detail: err.message,
      }),
    ),
    Match.tag("ValidationFailedError", (err) =>
      McpToolError.make({
        code: "VALIDATION",
        detail: err.message,
      }),
    ),
    Match.tag("DatabaseError", "StorageError", "TransportError", () =>
      McpToolError.make({
        code: "INTERNAL",
        detail: "unexpected error",
      }),
    ),
    Match.exhaustive,
  );

/** Clients get "unexpected error" for these, so the log is where the cause shows. */
export const logInternalError =
  (message: string) =>
  (error: MessageLayerDomainError): Effect.Effect<void> =>
    Match.value(error).pipe(
      Match.tag("DatabaseError", "StorageError", "TransportError", (err) =>
        Effect.logError(message, {
          operation: err.operation,
          message: err.message,
        }).pipe(Effect.andThen(err.pipe(Cause.fail, ErrorReporter.report))),
      ),
      Match.orElse(() => Effect.void),
    );

export const logDefects = <A, E, R>(self: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
  Effect.tapDefect(self, (defect) => Effect.logError("Unhandled MCP events defect", defect));
