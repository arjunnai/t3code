// Zero-Effect relay core for the per-session stdio bridge and `acp-mcp-call`. binMain imports
// this module directly so bridge processes never evaluate the Effect runtime or its chunks.
// Relay JSON-RPC verbatim; schema decoding would reject foreign payloads.
import {
  MCP_TOOL_EXPOSURE_HEADER,
  type McpToolExposureMode,
  parseMcpToolExposureMode,
} from "@t3tools/provider-core/server/mcpToolExposure";
import {
  discardResponseBodyAsync,
  responsePayloadsAsync,
} from "@t3tools/shared/mcpResponsePayloadsCore";

interface JsonRpcEnvelope {
  readonly id?: unknown;
  readonly method?: unknown;
  readonly params?: unknown;
  readonly error?: unknown;
  readonly result?: unknown;
}

export interface AcpMcpBridgeRpcError {
  readonly code: number;
  readonly message: string;
}

/** Transport failure for the pure bridge core; Effect callers map it to `AcpMcpBridgeError`. */
// oxlint-disable-next-line effecttsgo/extends-native-error -- This module must not import Effect Schema; Effect callers convert it.
export class AcpMcpBridgeFailure extends Error {
  readonly rpcError: AcpMcpBridgeRpcError | undefined;

  constructor(
    message: string,
    options: { readonly cause?: unknown; readonly rpcError?: AcpMcpBridgeRpcError } = {},
  ) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = "AcpMcpBridgeFailure";
    this.rpcError = options.rpcError;
  }
}

const failureOf = (cause: unknown): AcpMcpBridgeFailure =>
  cause instanceof AcpMcpBridgeFailure
    ? cause
    : new AcpMcpBridgeFailure(cause instanceof Error ? cause.message : String(cause), { cause });

const decodeRpcError = (value: unknown): AcpMcpBridgeRpcError | undefined => {
  if (typeof value !== "object" || value === null) return undefined;
  const { code, message } = value as { readonly code?: unknown; readonly message?: unknown };
  return typeof code === "number" && typeof message === "string" ? { code, message } : undefined;
};

const asEnvelope = (value: unknown): JsonRpcEnvelope | null =>
  typeof value === "object" && value !== null ? (value as JsonRpcEnvelope) : null;

const MCP_PROTOCOL_VERSION = "2025-06-18";

function protocolVersionOf(entry: unknown): string | null {
  const result = asEnvelope(entry)?.result;
  const version =
    typeof result === "object" && result !== null
      ? (result as { readonly protocolVersion?: unknown }).protocolVersion
      : undefined;
  return typeof version === "string" && version.length > 0 ? version : null;
}

/** 2026-07-28 requests name their protocol in `_meta` instead of negotiating it with `initialize`. */
function protocolVersionClaimOf(envelope: JsonRpcEnvelope): string | null {
  const params = envelope.params;
  const meta =
    typeof params === "object" && params !== null
      ? (params as { readonly _meta?: unknown })._meta
      : undefined;
  const version =
    typeof meta === "object" && meta !== null
      ? (meta as Record<string, unknown>)["io.modelcontextprotocol/protocolVersion"]
      : undefined;
  return typeof version === "string" && version.length > 0 ? version : null;
}

const BASE64_HEADER_PREFIX = "=?base64?";
const BASE64_HEADER_SUFFIX = "?=";

// https://modelcontextprotocol.io/specification/2026-07-28/basic/transports#custom-headers-from-tool-parameters
const routingHeaderValue = (value: string) =>
  /^[\x20-\x7e]*$/.test(value) &&
  value.trim() === value &&
  !(value.startsWith(BASE64_HEADER_PREFIX) && value.endsWith(BASE64_HEADER_SUFFIX))
    ? value
    : `${BASE64_HEADER_PREFIX}${Buffer.from(value, "utf8").toString("base64")}${BASE64_HEADER_SUFFIX}`;

/** The 2026-07-28 transport requires `Mcp-Method`, and `Mcp-Name` for named targets. */
function routingHeadersOf(envelope: JsonRpcEnvelope): Record<string, string> {
  const method = envelope.method;
  if (typeof method !== "string") return {};
  const params = envelope.params;
  const target =
    typeof params === "object" && params !== null
      ? (params as Record<string, unknown>)[method === "resources/read" ? "uri" : "name"]
      : undefined;
  const named = method === "tools/call" || method === "prompts/get" || method === "resources/read";
  return named && typeof target === "string"
    ? { "mcp-method": method, "mcp-name": routingHeaderValue(target) }
    : { "mcp-method": method };
}

function replyToServerRequest(envelope: JsonRpcEnvelope): unknown {
  return envelope.method === "ping"
    ? { jsonrpc: "2.0", id: envelope.id, result: {} }
    : { jsonrpc: "2.0", id: envelope.id, error: { code: -32601, message: "Method not found" } };
}

export interface AcpMcpToolSessionOptions {
  readonly endpoint: string;
  readonly authorization: string;
  readonly clientName: string;
  readonly fetchImplementation?: (url: string, init?: RequestInit) => Promise<Response>;
}

export interface AcpMcpToolSession {
  /** Resolves to the JSON-RPC `result` of `tools/call`, a `CallToolResult`. */
  readonly call: (
    tool: string,
    args: Readonly<Record<string, unknown>>,
    signal?: AbortSignal,
  ) => Promise<unknown>;
  readonly close: () => Promise<void>;
}

/**
 * One initialized MCP session over T3 Code's HTTP endpoint. A failed handshake still closes the
 * session the server opened before rethrowing.
 */
export async function openAcpMcpToolSession(
  options: AcpMcpToolSessionOptions,
  signal?: AbortSignal,
): Promise<AcpMcpToolSession> {
  const fetchImplementation = options.fetchImplementation ?? fetch;
  let sessionId: string | null = null;
  let protocolVersion: string | null = null;
  let nextId = 0;

  const headers = () => ({
    accept: "application/json, text/event-stream",
    authorization: options.authorization,
    ...(sessionId === null ? {} : { "mcp-session-id": sessionId }),
    ...(protocolVersion === null ? {} : { "mcp-protocol-version": protocolVersion }),
  });

  const send = async (message: unknown, signal?: AbortSignal): Promise<ReadonlyArray<unknown>> => {
    let response: Response;
    try {
      response = await fetchImplementation(options.endpoint, {
        method: "POST",
        headers: { "content-type": "application/json", ...headers() },
        body: JSON.stringify(message),
        ...(signal === undefined ? {} : { signal }),
      });
    } catch (cause) {
      throw failureOf(cause);
    }
    sessionId = response.headers.get("mcp-session-id") ?? sessionId;
    if (!response.ok) {
      await discardResponseBodyAsync(response);
      throw new AcpMcpBridgeFailure(`T3 Code MCP endpoint responded with HTTP ${response.status}.`);
    }
    const payloads: Array<unknown> = [];
    try {
      for await (const payload of responsePayloadsAsync(response)) {
        protocolVersion = protocolVersionOf(payload) ?? protocolVersion;
        const envelope = asEnvelope(payload);
        if (envelope?.id !== undefined && typeof envelope.method === "string") {
          await send(replyToServerRequest(envelope), signal);
        }
        payloads.push(payload);
      }
    } catch (cause) {
      throw failureOf(cause);
    }
    return payloads;
  };

  const request = async (
    method: string,
    params: unknown,
    signal?: AbortSignal,
  ): Promise<JsonRpcEnvelope> => {
    const id = `t3-cli-${nextId++}`;
    const responses = await send({ jsonrpc: "2.0", id, method, params }, signal);
    const envelope = asEnvelope(responses.find((entry) => asEnvelope(entry)?.id === id));
    if (envelope === null || envelope.error !== undefined) {
      const rpcError = decodeRpcError(envelope?.error);
      throw new AcpMcpBridgeFailure(
        `T3 Code MCP ${method} failed${envelope?.error === undefined ? "." : `: ${JSON.stringify(envelope.error)}`}`,
        rpcError === undefined ? {} : { rpcError },
      );
    }
    return envelope;
  };

  const close = async (): Promise<void> => {
    if (sessionId === null) return;
    try {
      const response = await fetchImplementation(options.endpoint, {
        method: "DELETE",
        headers: headers(),
      });
      await discardResponseBodyAsync(response);
    } catch {
      // Terminating a session is best-effort; the server drops idle sessions itself.
    }
  };

  try {
    await request(
      "initialize",
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        capabilities: {},
        clientInfo: { name: options.clientName, version: "0.0.0" },
      },
      signal,
    );
    await send({ jsonrpc: "2.0", method: "notifications/initialized" }, signal);
  } catch (cause) {
    await close();
    throw cause;
  }

  return {
    call: async (tool, args, signal) =>
      (await request("tools/call", { name: tool, arguments: args }, signal)).result,
    close,
  };
}

export interface AcpMcpStdioBridgeOptions {
  readonly endpoint: string;
  readonly authorization: string;
  readonly toolExposure?: McpToolExposureMode | undefined;
  readonly input: NodeJS.ReadableStream;
  readonly output: { write(chunk: string): unknown };
  readonly fetchImplementation?: (url: string, init?: RequestInit) => Promise<Response>;
}

async function* inputLines(input: NodeJS.ReadableStream): AsyncGenerator<string> {
  const decoder = new TextDecoder();
  let leftover = "";
  let midCRLF = false;
  for await (const chunk of input) {
    const bytes = typeof chunk === "string" ? Buffer.from(chunk) : (chunk as Uint8Array);
    const text = decoder.decode(bytes, { stream: true });
    if (text.length === 0) continue;
    let from = 0;
    let indexOfCR = text.indexOf("\r");
    let indexOfLF = text.indexOf("\n");
    if (midCRLF) {
      if (indexOfLF === 0) {
        from = 1;
        indexOfLF = text.indexOf("\n", from);
      }
      midCRLF = false;
    }
    const lines: Array<string> = [];
    while (indexOfCR !== -1 || indexOfLF !== -1) {
      if (indexOfCR === -1 || (indexOfLF !== -1 && indexOfLF < indexOfCR)) {
        lines.push(leftover + text.slice(from, indexOfLF));
        leftover = "";
        from = indexOfLF + 1;
        indexOfLF = text.indexOf("\n", from);
      } else {
        lines.push(leftover + text.slice(from, indexOfCR));
        leftover = "";
        if (text.length === indexOfCR + 1) {
          midCRLF = true;
          from = text.length;
          indexOfCR = -1;
        } else {
          from = indexOfCR + (indexOfLF === indexOfCR + 1 ? 2 : 1);
          indexOfCR = text.indexOf("\r", from);
          indexOfLF = text.indexOf("\n", from);
        }
      }
    }
    leftover += text.slice(from);
    for (const line of lines) yield line;
  }
  const tail = decoder.decode();
  if (tail.length > 0) leftover += tail;
  if (leftover.length > 0) yield leftover;
}

export async function runAcpMcpStdioBridgeAsync(
  options: AcpMcpStdioBridgeOptions,
  signal?: AbortSignal,
): Promise<void> {
  const fetchImplementation = options.fetchImplementation ?? fetch;
  let sessionId: string | null = null;
  let protocolVersion: string | null = null;
  let sessionGeneration = 0;
  const running = new Set<Promise<void>>();
  // 2026-07-28 cancels a request by closing its HTTP stream; the server ignores `notifications/cancelled`.
  const sessionless = new Map<unknown, AbortController>();
  // Order only session establishment; SSE responses must bypass it to avoid deadlock.
  let sessionBarrier: Promise<void> = Promise.resolve();
  let sessionBarrierPending = false;

  const writeMessage = (message: unknown): void => {
    options.output.write(`${JSON.stringify(message)}\n`);
  };

  const respondWithError = (requestId: unknown, message: string, code = -32603): void => {
    writeMessage({ jsonrpc: "2.0", id: requestId ?? null, error: { code, message } });
  };

  const handleServerPayload = (payload: unknown, requestGeneration: number): void => {
    for (const entry of Array.isArray(payload) ? payload : [payload]) {
      if (requestGeneration === sessionGeneration) {
        protocolVersion = protocolVersionOf(entry) ?? protocolVersion;
      }
      writeMessage(entry);
    }
  };

  const forward = async (
    line: string,
    envelope: JsonRpcEnvelope,
    requestSignal: AbortSignal,
  ): Promise<void> => {
    try {
      if (requestSignal.aborted) return;
      // Re-initializing starts a new session; MCP rejects initialize carrying a prior session id.
      if (envelope.method === "initialize") {
        sessionGeneration += 1;
        sessionId = null;
        protocolVersion = null;
      }
      const requestGeneration = sessionGeneration;
      const requestProtocolVersion = protocolVersionClaimOf(envelope) ?? protocolVersion;
      const response = await fetchImplementation(options.endpoint, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          authorization: options.authorization,
          ...(options.toolExposure === undefined
            ? {}
            : { [MCP_TOOL_EXPOSURE_HEADER]: options.toolExposure }),
          ...(sessionId === null ? {} : { "mcp-session-id": sessionId }),
          ...(requestProtocolVersion === null
            ? {}
            : { "mcp-protocol-version": requestProtocolVersion }),
          ...routingHeadersOf(envelope),
        },
        body: line,
        signal: requestSignal,
      });
      if (requestGeneration === sessionGeneration) {
        sessionId = response.headers.get("mcp-session-id") ?? sessionId;
      }
      if (!response.ok) {
        if (envelope.id !== undefined) {
          respondWithError(
            envelope.id,
            `T3 Code MCP endpoint responded with HTTP ${response.status}.`,
          );
        }
        await discardResponseBodyAsync(response);
        return;
      }
      for await (const payload of responsePayloadsAsync(response)) {
        handleServerPayload(payload, requestGeneration);
      }
    } catch (cause) {
      if (envelope.id === undefined || requestSignal.aborted) return;
      respondWithError(
        envelope.id,
        `T3 Code MCP bridge request failed: ${cause instanceof Error ? cause.message : String(cause)}`,
      );
    }
  };

  const newController = (): AbortController => {
    const controller = new AbortController();
    if (signal !== undefined) {
      if (signal.aborted) controller.abort();
      else signal.addEventListener("abort", () => controller.abort(), { once: true });
    }
    return controller;
  };

  const track = (
    promise: Promise<void>,
    sessionlessId?: unknown,
    controller?: AbortController,
  ): void => {
    running.add(promise);
    if (sessionlessId !== undefined && controller !== undefined) {
      sessionless.set(sessionlessId, controller);
    }
    const cleanup = () => {
      running.delete(promise);
      if (
        sessionlessId !== undefined &&
        controller !== undefined &&
        sessionless.get(sessionlessId) === controller
      ) {
        sessionless.delete(sessionlessId);
      }
    };
    void promise.then(cleanup, cleanup);
  };

  const launch = (
    task: (controller: AbortController) => Promise<void>,
    sessionlessId?: unknown,
  ): void => {
    const controller = newController();
    track(task(controller), sessionlessId, controller);
  };

  const dispatch = (line: string): void => {
    if (line.trim().length === 0) return;
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      respondWithError(null, "Parse error", -32700);
      return;
    }
    const envelope = asEnvelope(parsed);
    if (envelope === null) return;
    const isResponse = envelope.id !== undefined && ("result" in envelope || "error" in envelope);
    const isSessionHandshake =
      envelope.method === "initialize" || envelope.method === "notifications/initialized";
    if (isResponse) {
      launch((controller) => forward(line, envelope, controller.signal));
      return;
    }
    if (isSessionHandshake) {
      const prior = sessionBarrier;
      const controller = newController();
      const promise = prior.then(() => forward(line, envelope, controller.signal));
      running.add(promise);
      const barrier = promise.then(
        () => undefined,
        () => undefined,
      );
      sessionBarrier = barrier;
      sessionBarrierPending = true;
      const cleanup = () => {
        running.delete(promise);
        if (sessionBarrier === barrier) sessionBarrierPending = false;
      };
      void promise.then(cleanup, cleanup);
      return;
    }
    if (envelope.method === "notifications/cancelled") {
      const params = envelope.params;
      const cancelled = sessionless.get(
        typeof params === "object" && params !== null
          ? (params as { readonly requestId?: unknown }).requestId
          : undefined,
      );
      if (cancelled !== undefined) {
        cancelled.abort();
        return;
      }
    }
    const sessionlessId = protocolVersionClaimOf(envelope) === null ? undefined : envelope.id;
    launch((controller) => {
      const requestSignal = controller.signal;
      return sessionBarrierPending
        ? sessionBarrier.then(() => forward(line, envelope, requestSignal))
        : forward(line, envelope, requestSignal);
    }, sessionlessId);
  };

  try {
    for await (const line of inputLines(options.input)) {
      dispatch(line);
    }
  } catch {
    // An input error ends the session like EOF; in-flight requests still settle below.
  }
  await Promise.allSettled(running);
}

async function readStdin(): Promise<string> {
  const chunks: Array<Buffer> = [];
  for await (const chunk of process.stdin) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
  }
  return Buffer.concat(chunks).toString("utf8");
}

/** Avoid heavy imports on the ACP first-message path. */
export async function runAcpMcpCliFastPath(
  command: "acp-mcp-bridge" | "acp-mcp-call",
  args: ReadonlyArray<string>,
): Promise<void> {
  const endpoint = process.env.T3_ACP_MCP_ENDPOINT;
  const authorization = process.env.T3_ACP_MCP_AUTHORIZATION;
  if (endpoint === undefined || authorization === undefined) {
    process.stderr.write(`${command} requires T3_ACP_MCP_ENDPOINT and T3_ACP_MCP_AUTHORIZATION.\n`);
    process.exitCode = 2;
    return;
  }
  if (command === "acp-mcp-bridge") {
    const toolExposure = parseMcpToolExposureMode(process.env.T3_ACP_MCP_TOOL_EXPOSURE);
    await runAcpMcpStdioBridgeAsync({
      endpoint,
      authorization,
      ...(toolExposure === undefined ? {} : { toolExposure }),
      input: process.stdin,
      output: process.stdout,
    });
    return;
  }
  const [tool, argumentsArg] = args;
  if (tool === undefined || argumentsArg === undefined) {
    process.stderr.write(
      "acp-mcp-call requires <tool> and <arguments-json>, or - to read it from stdin.\n",
    );
    process.exitCode = 2;
    return;
  }
  // Windows PowerShell 5.1 strips the quotes from JSON passed as an argument; stdin keeps them.
  const argumentsJson = argumentsArg === "-" ? await readStdin() : argumentsArg;
  let parsed: unknown;
  try {
    parsed = JSON.parse(argumentsJson);
  } catch {
    process.stderr.write("acp-mcp-call arguments must be valid JSON.\n");
    process.exitCode = 2;
    return;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    process.stderr.write("acp-mcp-call arguments must be a JSON object.\n");
    process.exitCode = 2;
    return;
  }
  let result: unknown;
  try {
    const session = await openAcpMcpToolSession({
      endpoint,
      authorization,
      clientName: "t3-code-acp-cli",
    });
    try {
      result = await session.call(tool, parsed as Record<string, unknown>);
    } finally {
      await session.close();
    }
  } catch (cause) {
    const failure = failureOf(cause);
    const { rpcError, message } = failure;
    // Effect's MCP server words an unknown or hidden tool exactly this way.
    const missing = rpcError?.code === -32602 && rpcError.message === `Tool '${tool}' not found`;
    process.stderr.write(
      missing
        ? `acp-mcp-call: Tool '${tool}' not found. This command reaches only T3 Code's own tools; tools of other MCP servers are not served here.\n`
        : `acp-mcp-call ${tool} failed: ${message.replaceAll(/\s*\n\s*/g, " ")}\n`,
    );
    process.exitCode = 1;
    return;
  }
  // Terminal callers see both fields, unlike native MCP clients that choose one.
  if (
    typeof result === "object" &&
    result !== null &&
    "structuredContent" in result &&
    result.structuredContent !== undefined &&
    "content" in result &&
    Array.isArray(result.content)
  ) {
    const encoded = JSON.stringify(result.structuredContent);
    result = {
      ...result,
      content: result.content.filter(
        (part: unknown) =>
          !(
            typeof part === "object" &&
            part !== null &&
            "type" in part &&
            part.type === "text" &&
            "text" in part &&
            part.text === encoded
          ),
      ),
    };
  }
  process.stdout.write(`${JSON.stringify(result)}\n`);
}
