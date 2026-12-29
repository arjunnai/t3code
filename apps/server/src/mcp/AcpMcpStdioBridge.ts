import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";

import {
  AcpMcpBridgeFailure,
  openAcpMcpToolSession,
  runAcpMcpStdioBridgeAsync,
  type AcpMcpStdioBridgeOptions,
  type AcpMcpToolSessionOptions,
} from "./AcpMcpBridgeCore.ts";

export { runAcpMcpCliFastPath } from "./AcpMcpBridgeCore.ts";
export type { AcpMcpStdioBridgeOptions } from "./AcpMcpBridgeCore.ts";

const JsonRpcError = Schema.Struct({ code: Schema.Number, message: Schema.String });

export class AcpMcpBridgeError extends Schema.TaggedError<AcpMcpBridgeError>()(
  "AcpMcpBridgeError",
  {
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
    /** The JSON-RPC error the server answered with, when it answered. */
    rpcError: Schema.optional(JsonRpcError),
  },
) {}

const isAcpMcpBridgeError = Schema.is(AcpMcpBridgeError);

const bridgeError = (cause: unknown): AcpMcpBridgeError =>
  isAcpMcpBridgeError(cause)
    ? cause
    : cause instanceof AcpMcpBridgeFailure
      ? new AcpMcpBridgeError({
          message: cause.message,
          ...(cause.cause === undefined ? {} : { cause: cause.cause }),
          ...(cause.rpcError === undefined ? {} : { rpcError: cause.rpcError }),
        })
      : new AcpMcpBridgeError({
          message: cause instanceof Error ? cause.message : String(cause),
          cause,
        });

export interface McpToolSessionOptions extends AcpMcpToolSessionOptions {}

export interface McpToolSession {
  /** Resolves to the JSON-RPC `result` of `tools/call`, a `CallToolResult`. */
  readonly call: (
    tool: string,
    args: Readonly<Record<string, unknown>>,
  ) => Effect.Effect<unknown, AcpMcpBridgeError>;
}

/**
 * One initialized MCP session over T3 Code's HTTP endpoint, terminated when
 * the scope closes. Used by the ACP terminal fallback and `t3 thread`.
 */
export const mcpToolSession = (
  options: McpToolSessionOptions,
): Effect.Effect<McpToolSession, AcpMcpBridgeError, Scope.Scope> =>
  Effect.acquireRelease(
    Effect.tryPromise({
      try: (signal) => openAcpMcpToolSession(options, signal),
      catch: bridgeError,
    }),
    (session) => Effect.promise(() => session.close()),
  ).pipe(
    Effect.map((session) => ({
      call: (tool, args) =>
        Effect.tryPromise({
          try: (signal) => session.call(tool, args, signal),
          catch: bridgeError,
        }),
    })),
  );

export function runAcpMcpStdioBridge(options: AcpMcpStdioBridgeOptions): Effect.Effect<void> {
  return Effect.promise((signal) => runAcpMcpStdioBridgeAsync(options, signal));
}
