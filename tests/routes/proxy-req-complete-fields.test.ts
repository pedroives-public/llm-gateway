import http from "node:http";
import { describe, expect, it, vi } from "vitest";
import type { CircuitBreaker } from "../../src/reliability/circuit-breaker.js";
import type { AcceptedStream } from "../../src/upstream/stream.js";
import { stubBreaker } from "../helpers/breaker-stubs.js";
import { bearer } from "../helpers/fake-auth-db.js";
import { buildProxyApp } from "../helpers/proxy-app.js";
import {
  UPSTREAM_CLOSE_DEADLINE_MS,
  withinDeadline,
} from "../helpers/streaming-seams.js";
import {
  makeLogCapture,
  type CapturedLog,
  type LogCapture,
} from "../log-capture.js";

// The exact fields of req_complete on each end that writes the line in its own
// place in the code. The end of an error outcome writes it in one more place,
// and the cells of the upstream 3xx boundary cover that one. upstream_status
// belongs to a blocked 3xx alone, so it is in none of the lists below.

// Fields the logger adds to every line. They are not part of an event.
const LOGGER_FIELDS = ["hostname", "level", "pid", "reqId", "time"];

const FIELDS_WITHOUT_TERMINAL = [
  "attempts",
  "duration_ms",
  "error_class",
  "event",
  "gateway_overhead_ms",
  "req_id",
  "retry_disposition",
  "status",
  "stream",
  "upstream_duration_ms",
];

const FIELDS_WITH_TERMINAL = [
  "attempts",
  "duration_ms",
  "error_class",
  "event",
  "gateway_overhead_ms",
  "req_id",
  "retry_disposition",
  "status",
  "stream",
  "terminal",
  "upstream_duration_ms",
];

const FIELDS_RULE =
  "req_complete carries exactly these fields on this end: upstream_status belongs to a blocked 3xx alone";

// The streaming total-duration deadline.
const TOTAL_DURATION_MS = 280_000;

const validBody = {
  model: "gpt-4o-mini",
  messages: [{ role: "user", content: "hi" }],
};

const fastFailBreaker: CircuitBreaker = {
  ...stubBreaker,
  tryAcquire: () => ({ kind: "FAST_FAIL" }),
  getState: () => "OPEN",
};

function eventFields(line: CapturedLog | undefined): string[] {
  return Object.keys(line ?? {})
    .filter((key) => !LOGGER_FIELDS.includes(key))
    .sort();
}

function acceptedStream(body: ReadableStream<Uint8Array>): AcceptedStream {
  return { kind: "accepted_stream", status: 200, reader: body.getReader() };
}

// A body that never yields a byte. Its pending read rejects with the request
// signal's own reason when that signal aborts, as an undici body does.
function silentStream(signal: AbortSignal): AcceptedStream {
  return acceptedStream(
    new ReadableStream<Uint8Array>({
      start(controller) {
        signal.addEventListener(
          "abort",
          () => {
            controller.error(signal.reason);
          },
          { once: true },
        );
      },
      pull() {
        return new Promise<void>(() => {});
      },
    }),
  );
}

function notJsonFirstFrame(): AcceptedStream {
  return acceptedStream(
    new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode("data: not-json\n\n"));
      },
    }),
  );
}

// A first read that rejects with an error the recognizer does not know.
function unrecognizedRejection(): AcceptedStream {
  return acceptedStream(
    new ReadableStream<Uint8Array>({
      pull(controller) {
        controller.error(new Error("a rejection the recognizer does not know"));
      },
    }),
  );
}

type Scene = {
  breaker?: CircuitBreaker;
  streaming?: (signal: AbortSignal) => AcceptedStream;
};

async function buildScene({ breaker, streaming }: Scene) {
  const capture = makeLogCapture();
  let streamingCalls = 0;
  const app = await buildProxyApp({
    breaker: breaker ?? stubBreaker,
    logger: capture.logger,
    streamingEnabled: true,
    upstreamBuffered: () =>
      Promise.resolve({ kind: "ok", status: 200, body_parsed: {} }),
    upstreamStreaming: (_body, signal) => {
      streamingCalls += 1;
      if (streaming === undefined) {
        return Promise.reject(
          new Error("this scene must not reach the streaming call"),
        );
      }
      return Promise.resolve(streaming(signal));
    },
  });
  return { app, capture, streamingCalls: () => streamingCalls };
}

function expectReqComplete(
  capture: LogCapture,
  ends: { status: number; terminal: string | undefined },
  fields: string[],
): void {
  const complete = capture.byEvent("req_complete");
  expect(complete, "the request writes one req_complete").toHaveLength(1);
  // Positive control: the scene reached the end it claims to reach. Without
  // it, the field list below could be read from another end.
  expect(
    { status: complete[0]?.status, terminal: complete[0]?.terminal },
    "the scene needs the request to end here",
  ).toStrictEqual(ends);
  expect(eventFields(complete[0]), FIELDS_RULE).toStrictEqual(fields);
}

describe("req_complete: the exact fields of each end", () => {
  it.each([
    {
      end: "a buffered success",
      scene: {},
      stream: false,
      ends: { status: 200, terminal: undefined },
      fields: FIELDS_WITHOUT_TERMINAL,
    },
    {
      end: "a fast-fail with the breaker open",
      scene: { breaker: fastFailBreaker },
      stream: false,
      ends: { status: 503, terminal: "FAST_FAIL" },
      fields: FIELDS_WITH_TERMINAL,
    },
    {
      end: "a first frame that is not JSON",
      scene: { streaming: notJsonFirstFrame },
      stream: true,
      ends: { status: 502, terminal: "FIRST_FRAME_NOT_JSON" },
      fields: FIELDS_WITH_TERMINAL,
    },
    {
      end: "a first read that rejects with an unknown error",
      scene: { streaming: unrecognizedRejection },
      stream: true,
      ends: { status: 500, terminal: "UNRECOGNIZED_REJECTION" },
      fields: FIELDS_WITH_TERMINAL,
    },
  ])("$end", async ({ scene, stream, ends, fields }) => {
    const { app, capture } = await buildScene(scene);
    try {
      await app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { authorization: bearer() },
        payload: { ...validBody, stream },
      });
      expectReqComplete(capture, ends, fields);
    } finally {
      await app.close();
    }
  });

  it("a deadline that fires before the first frame", async () => {
    const { app, capture } = await buildScene({ streaming: silentStream });
    vi.useFakeTimers();
    try {
      const request = app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { authorization: bearer() },
        payload: { ...validBody, stream: true },
      });
      await vi.advanceTimersByTimeAsync(TOTAL_DURATION_MS);
      await request;
      expectReqComplete(
        capture,
        { status: 504, terminal: "TOTAL_TIMEOUT" },
        FIELDS_WITH_TERMINAL,
      );
    } finally {
      vi.useRealTimers();
      await app.close();
    }
  });

  it("a client that leaves before the first frame", async () => {
    const { app, capture, streamingCalls } = await buildScene({
      streaming: silentStream,
    });
    await app.listen({ port: 0, host: "127.0.0.1" });
    const address = app.server.address();
    if (address === null || typeof address === "string") {
      throw new Error("the app did not listen on a TCP port");
    }

    const until = async (ready: () => boolean, sentence: string) => {
      let stopped = false;
      const poll = async () => {
        while (!stopped && !ready()) {
          await new Promise<void>((resolve) => {
            setImmediate(resolve);
          });
        }
      };
      try {
        await withinDeadline(poll(), UPSTREAM_CLOSE_DEADLINE_MS, sentence);
      } finally {
        stopped = true;
      }
    };

    const payload = JSON.stringify({ ...validBody, stream: true });
    const client = http.request({
      host: "127.0.0.1",
      port: address.port,
      method: "POST",
      path: "/v1/chat/completions",
      headers: {
        authorization: bearer(),
        "content-type": "application/json",
        "content-length": String(Buffer.byteLength(payload)),
      },
    });
    client.on("error", () => {});

    try {
      client.end(payload);
      await until(
        () => streamingCalls() === 1,
        "the scene needs the request to reach the streaming call",
      );
      client.destroy();
      await until(
        () => capture.byEvent("req_complete").length > 0,
        "a client that leaves before the first frame must end the request with its own req_complete",
      );
      expectReqComplete(
        capture,
        { status: 499, terminal: "CLIENT_GONE" },
        FIELDS_WITH_TERMINAL,
      );
    } finally {
      client.destroy();
      await app.close();
    }
  });
});
