import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import type { FastifyInstance } from "fastify";
import { buildApp } from "../../src/app.js";
import { proxyRoute } from "../../src/routes/proxy.js";
import type {
  CircuitBreaker,
  RequestOutcome,
} from "../../src/reliability/circuit-breaker.js";
import type { ErrorOutcome } from "../../src/upstream/outcome.js";
import { bearer, fakeAuthDb } from "../helpers/fake-auth-db.js";
import {
  makeLogCapture,
  type CapturedLog,
  type LogCapture,
} from "../log-capture.js";

// An upstream 421 says the server that was reached will not answer for the
// request's target on that connection. The runtime has already re-sent the
// request once by the time the gateway sees the status, so the gateway treats
// it as the upstream's answer arriving unusable: the consumer gets a
// deterministic 502 written by the gateway, the breaker takes a FAILURE, and
// no retry is spent. The gateway never answers 421 to its own consumer.

const SANITIZED_MISDIRECTED_BODY = {
  error: {
    message: "upstream misdirected request",
    type: "server_error",
    code: "upstream_misdirected",
  },
};

// Fields the logger adds to every line. They are not part of an event.
const LOGGER_FIELDS = ["hostname", "level", "pid", "reqId", "time"];

// A 421 names itself through its terminal, so its req_complete carries the
// fields of every other terminal and nothing more. upstream_status belongs to
// a blocked 3xx alone.
const MISDIRECTED_REQ_COMPLETE_FIELDS = [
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

function eventFields(line: CapturedLog | undefined): string[] {
  return Object.keys(line ?? {})
    .filter((key) => !LOGGER_FIELDS.includes(key))
    .sort();
}

// Both calls end in the same decision: a streaming request whose upstream
// answers 421 at the head is not an accepted stream.
const TRANSPORTS = [
  { transport: "buffered", stream: false },
  { transport: "streaming", stream: true },
] as const;

type ProbeResult = {
  res: Awaited<ReturnType<FastifyInstance["inject"]>>;
  recorded: RequestOutcome[];
  upstreamCalls: number;
  otherCallUses: number;
  capture: LogCapture;
};

async function injectScripted(
  script: ErrorOutcome[],
  stream: boolean,
): Promise<ProbeResult> {
  let bufferedCalls = 0;
  let streamingCalls = 0;
  const nextOutcome = (index: number): Promise<ErrorOutcome> => {
    const next = script[index] ?? script[script.length - 1];
    if (next === undefined) {
      throw new Error("upstream script is empty");
    }
    return Promise.resolve(next);
  };
  const recorded: RequestOutcome[] = [];
  const recordingBreaker: CircuitBreaker = {
    tryAcquire: () => ({ kind: "NORMAL" }),
    recordResult: (outcome) => {
      recorded.push(outcome);
    },
    getState: () => "CLOSED",
    close: () => {},
  };
  const capture = makeLogCapture();

  const app = await buildApp({
    logger: capture.logger,
    db: fakeAuthDb(randomUUID()),
    registerProtected: async (scope) => {
      await scope.register(proxyRoute, {
        breaker: recordingBreaker,
        streamingEnabled: true,
        upstreamBuffered: () => {
          const index = bufferedCalls;
          bufferedCalls += 1;
          return nextOutcome(index);
        },
        upstreamStreaming: () => {
          const index = streamingCalls;
          streamingCalls += 1;
          return nextOutcome(index);
        },
      });
    },
  });

  try {
    const res = await app.inject({
      method: "POST",
      url: "/v1/chat/completions",
      headers: { authorization: bearer() },
      payload: {
        model: "gpt-4o-mini",
        messages: [{ role: "user", content: "hi" }],
        ...(stream ? { stream: true } : {}),
      },
    });
    return {
      res,
      recorded,
      upstreamCalls: stream ? streamingCalls : bufferedCalls,
      otherCallUses: stream ? bufferedCalls : streamingCalls,
      capture,
    };
  } finally {
    await app.close();
  }
}

describe("upstream 421: sanitized terminal, breaker failure", () => {
  it.each(TRANSPORTS)(
    "answers a 421 outcome on the $transport call with the gateway's own 502: fixed body, no Retry-After, single attempt, breaker FAILURE, terminal UPSTREAM_MISDIRECTED",
    async ({ stream }) => {
      const { res, recorded, upstreamCalls, otherCallUses, capture } =
        await injectScripted(
          [
            {
              kind: "upstream_misdirected",
              status: 421,
            },
          ],
          stream,
        );

      expect(
        otherCallUses,
        "control of this test: the request used only the call it asked for",
      ).toBe(0);

      expect(
        res.statusCode,
        "a 421 is answered as the gateway's 502: never passed through, never a 500",
      ).toBe(502);
      expect(
        res.headers["x-gateway-error-class"],
        "the class says the upstream's answer arrived unusable",
      ).toBe("upstream-fault");
      expect(
        res.headers["retry-after"],
        "no upstream header reaches the consumer",
      ).toBeUndefined();
      expect(
        JSON.parse(res.payload),
        "the consumer sees the gateway's own body, nothing the upstream wrote",
      ).toEqual(SANITIZED_MISDIRECTED_BODY);

      expect(
        upstreamCalls,
        "a 421 is retry-ineligible: the gateway adds no attempt to the runtime's own re-send",
      ).toBe(1);
      expect(recorded, "a 421 counts toward the breaker").toEqual(["FAILURE"]);

      const complete = capture.byEvent("req_complete");
      expect(
        complete,
        "the request stays visible through req_complete",
      ).toHaveLength(1);
      expect(complete[0]).toMatchObject({
        status: 502,
        error_class: "upstream-fault",
        attempts: 1,
        retry_disposition: "ineligible",
      });
      expect(
        complete[0]?.terminal,
        "a 421 ends as its own terminal, not as another 4xx",
      ).toBe("UPSTREAM_MISDIRECTED");
      expect(
        eventFields(complete[0]),
        "upstream_status belongs to a blocked 3xx alone: a 421's req_complete carries exactly the fields of every other terminal",
      ).toStrictEqual(MISDIRECTED_REQ_COMPLETE_FIELDS);
    },
  );
});
