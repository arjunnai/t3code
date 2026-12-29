// Pure streaming helpers for opaque MCP HTTP responses. The bridge fast path imports this
// module directly, so it must stay free of Effect imports.
const SSE_EVENT_SEPARATOR = /(?:\r\n|\r(?!\n)|\n){2}/u;
// A separator is at most four characters, so one that a new chunk completes starts within the
// last three characters already read. Scanning only those plus the chunk keeps parsing linear.
const SEPARATOR_OVERLAP = 3;

function sseEventData(rawEvent: string): string {
  const lines = rawEvent.split(/\r\n|\r|\n/u);
  const eventType = lines.findLast((line) => line === "event" || line.startsWith("event:"));
  // MCP messages travel as default `message` events; other named events are not JSON-RPC.
  if (eventType !== undefined && !/^event(?:: ?(?:message)?)?$/u.test(eventType)) return "";
  return lines
    .filter((line) => line.startsWith("data:"))
    .map((line) => line.slice("data:".length).trimStart())
    .join("\n");
}

export async function* sseDataLines(
  reader: ReadableStreamDefaultReader<Uint8Array>,
): AsyncGenerator<string> {
  const decoder = new TextDecoder();
  let eventParts: string[] = [];
  let unscanned = "";
  while (true) {
    const { done, value } = await reader.read();
    if (done) return;
    let text = unscanned + decoder.decode(value, { stream: true });
    let separator = SSE_EVENT_SEPARATOR.exec(text);
    while (separator !== null) {
      eventParts.push(text.slice(0, separator.index));
      const data = sseEventData(eventParts.join(""));
      eventParts = [];
      text = text.slice(separator.index + separator[0].length);
      if (data.length > 0) yield data;
      separator = SSE_EVENT_SEPARATOR.exec(text);
    }
    const scannedLength = Math.max(0, text.length - SEPARATOR_OVERLAP);
    eventParts.push(text.slice(0, scannedLength));
    unscanned = text.slice(scannedLength);
  }
}

export async function readText(reader: ReadableStreamDefaultReader<Uint8Array>): Promise<string> {
  const decoder = new TextDecoder();
  let text = "";
  while (true) {
    const { done, value } = await reader.read();
    if (done) return text + decoder.decode();
    text += decoder.decode(value, { stream: true });
  }
}

export async function discardResponseBodyAsync(response: Response): Promise<void> {
  try {
    await response.body?.cancel();
  } catch {
    // A body that already closed or errored has nothing left to release.
  }
}

/** Yields each JSON payload of an MCP HTTP response, from SSE events or a plain JSON body. */
export async function* responsePayloadsAsync(response: Response): AsyncGenerator<unknown> {
  if (response.status === 202 || response.status === 204) {
    await discardResponseBodyAsync(response);
    return;
  }
  const body = response.body;
  if (body === null) return;
  const mediaType = (response.headers.get("content-type") ?? "").split(";", 1)[0]!.trim();
  const reader = body.getReader();
  try {
    if (mediaType.toLowerCase() === "text/event-stream") {
      for await (const data of sseDataLines(reader)) {
        yield JSON.parse(data);
      }
    } else {
      const text = await readText(reader);
      if (text.trim().length > 0) yield JSON.parse(text) as unknown;
    }
  } finally {
    try {
      await reader.cancel();
    } catch {
      // The stream may already be errored or closed.
    }
    reader.releaseLock();
  }
}
