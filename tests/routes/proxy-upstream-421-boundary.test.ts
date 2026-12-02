import http from "node:http";
import { afterEach, describe, expect, it, vi } from "vitest";
import type {
  CircuitBreaker,
  RequestOutcome,
} from "../../src/reliability/circuit-breaker.js";
import { createOpenAIClient } from "../../src/upstream/openai.js";
import { listenEphemeral } from "../helpers/ephemeral-server.js";
import { bearer } from "../helpers/fake-auth-db.js";
import { buildProxyApp } from "../helpers/proxy-app.js";
import {
  UPSTREAM_CLOSE_DEADLINE_MS,
  withinDeadline,
} from "../helpers/streaming-seams.js";
import { makeLogCapture } from "../log-capture.js";

// An upstream 421 at the real boundary: the real route, the real adapter, the
// runtime's own fetch and a local upstream. The runtime answers a 421 by
// sending the request once more inside the same fetch call, so every scene
// says what the upstream does on each of the two sends.

const SANITIZED_MISDIRECTED_BODY = {
  error: {
    message: "upstream misdirected request",
    type: "server_error",
    code: "upstream_misdirected",
  },
};

const reqBody = {
  model: "gpt-4o-mini",
  messages: [{ role: "user", content: "hi" }],
};

const TRANSPORTS = [
  { transport: "buffered", stream: false },
  { transport: "streaming", stream: true },
] as const;

type Answer = (res: http.ServerResponse) => void;

const endedAnswer: Answer = (res) => {
  res.writeHead(421, { "content-type": "application/json" });
  res.end('{"error":{"message":"misdirected"}}');
};

// A value that identifies the upstream's own text, so its absence from the
// consumer's answer can be read.
const BODY_CANARY = "upstream-body-canary-421";

// The second answer carries the upstream's text and a Retry-After header.
const textAnswer: Answer = (res) => {
  res.writeHead(421, { "content-type": "application/json", "retry-after": "7" });
  res.end(JSON.stringify({ error: { message: BODY_CANARY } }));
};

// Twice the adapter's 1 MiB response cap, ended at once.
const OVER_CAP_BYTES = 2 * 1024 * 1024;
const overCapAnswer: Answer = (res) => {
  res.writeHead(421, { "content-type": "text/plain" });
  res.end(Buffer.alloc(OVER_CAP_BYTES, 120));
};

const COMPLETION = {
  id: "chatcmpl-1",
  object: "chat.completion",
  choices: [{ index: 0, message: { role: "assistant", content: "hi" } }],
};
const CONTENT_FRAME =
  'data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"hi"}}]}\n\n';
const DONE_FRAME = "data: [DONE]\n\n";

// A successful second answer, in the shape each call expects.
const successAnswer =
  (stream: boolean): Answer =>
  (res) => {
    if (stream) {
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.end(CONTENT_FRAME + DONE_FRAME);
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(COMPLETION));
  };

// The head and the first bytes of a body that never ends. Only the gateway
// releasing the body can close this connection.
const openAnswer: Answer = (res) => {
  res.writeHead(421, { "content-type": "application/json" });
  res.write('{"error":');
};

type Send = {
  complete: boolean;
  bodyBytes: number;
  // Resolves with the response's `writableFinished` when its connection or
  // its response closes: `false` means the close came before the upstream
  // had finished the response.
  closed: Promise<boolean>;
};

// Keeps every response the runtime hands the adapter alive until the cell
// ends. The runtime releases the body of a response that was garbage
// collected, and the upstream would then see a close the gateway did not
// cause.
function holdResponsesAlive(): Response[] {
  const runtimeFetch = globalThis.fetch;
  const held: Response[] = [];
  vi.stubGlobal("fetch", async (...args: Parameters<typeof fetch>) => {
    const response = await runtimeFetch(...args);
    held.push(response);
    return response;
  });
  return held;
}

async function startScene(answers: readonly Answer[]) {
  const sends: Send[] = [];
  const server = http.createServer((req, res) => {
    const answer = answers[sends.length];
    const send: Send = {
      complete: false,
      bodyBytes: 0,
      closed: new Promise<boolean>((resolve) => {
        res.on("close", () => {
          resolve(res.writableFinished);
        });
      }),
    };
    sends.push(send);
    res.on("error", () => {});
    req.on("data", (chunk: Buffer) => {
      send.bodyBytes += chunk.length;
    });
    req.on("end", () => {
      send.complete = req.complete;
      if (answer === undefined) {
        // A send the scene did not plan for: the count below reports it.
        res.writeHead(500);
        res.end();
        return;
      }
      answer(res);
    });
  });
  const upstream = await listenEphemeral(server);
  const client = createOpenAIClient({
    apiKey: "deployment-key",
    baseURL: `http://127.0.0.1:${upstream.port}`,
  });
  const votes: RequestOutcome[] = [];
  const breaker: CircuitBreaker = {
    tryAcquire: () => ({ kind: "NORMAL" }),
    recordResult: (outcome) => {
      votes.push(outcome);
    },
    getState: () => "CLOSED",
    close: () => {},
  };
  const capture = makeLogCapture();
  const app = await buildProxyApp({
    breaker,
    streamingEnabled: true,
    logger: capture.logger,
    upstreamBuffered: client.buffered,
    upstreamStreaming: client.streaming,
  });
  const send = (stream: boolean) =>
    Promise.resolve(
      app.inject({
        method: "POST",
        url: "/v1/chat/completions",
        headers: { authorization: bearer() },
        payload: { ...reqBody, stream },
      }),
    );
  return {
    send,
    sends,
    votes,
    capture,
    close: async (pending: Promise<unknown>) => {
      // A cell that fails leaves the gateway reading the open body. Closing
      // the upstream's connections ends that read, so the app can close.
      server.closeAllConnections();
      await pending.catch(() => undefined);
      await app.close();
      await upstream.close();
    },
  };
}

// The runtime closes the first connection by itself before the second send,
// so only the second connection can show that the gateway released the body.
const SECOND_BODY_SCENES = [
  {
    second: "ends (control)",
    answer: endedAnswer,
    finished: true,
    closeRule:
      "control: the upstream finished its second response before the close",
  },
  {
    second: "stays open",
    answer: openAnswer,
    finished: false,
    closeRule:
      "the gateway released the second body: its connection closed before the upstream had finished the response",
  },
];

const secondBodyCells = SECOND_BODY_SCENES.flatMap((scene) =>
  TRANSPORTS.map((transport) => ({ ...scene, ...transport })),
);

describe("upstream 421 at the real boundary — the body of the second answer", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it.each(secondBodyCells)(
    "$transport call, the second 421 body $second: the consumer gets the gateway's 502 before the deadline",
    async ({ stream, answer, finished, closeRule }) => {
      const heldResponses = holdResponsesAlive();
      const scene = await startScene([endedAnswer, answer]);
      const pending = scene.send(stream);

      try {
        const response = await withinDeadline(
          pending,
          UPSTREAM_CLOSE_DEADLINE_MS,
          "the gateway did not decide the 421 at the response head: the consumer got no answer before the deadline",
        );

        expect(
          scene.sends.map((sent) => sent.complete),
          "the scene needs two complete requests at the upstream",
        ).toStrictEqual([true, true]);
        expect(
          {
            status: response.statusCode,
            errorClass: response.headers["x-gateway-error-class"],
            body: JSON.parse(response.payload) as unknown,
          },
          "a 421 is answered with the gateway's own 502, whole and exact",
        ).toStrictEqual({
          status: 502,
          errorClass: "upstream-fault",
          body: SANITIZED_MISDIRECTED_BODY,
        });
        expect(
          scene.votes,
          "a 421 counts toward the breaker, once",
        ).toStrictEqual(["FAILURE"]);
        expect(
          scene.capture.byEvent("req_complete").map((line) => line.terminal),
          "the request ends once, as UPSTREAM_MISDIRECTED",
        ).toStrictEqual(["UPSTREAM_MISDIRECTED"]);

        const secondFinished = await withinDeadline(
          scene.sends[1]?.closed ?? Promise.reject(new Error("no second send")),
          UPSTREAM_CLOSE_DEADLINE_MS,
          "the second 421 body was not released: the upstream saw no close of the second response before the deadline",
        );
        expect(secondFinished, closeRule).toBe(finished);
        expect(
          heldResponses,
          "the cell held the one response alive, so a collection did not cause the close above",
        ).toHaveLength(1);
      } finally {
        await scene.close(pending);
      }
    },
  );
});

// The second answer after a first 421 that ended. Nothing the upstream wrote
// reaches the consumer, and a body over the cap is not read either.
const UPSTREAM_TEXT_SCENES = [
  { second: "carries the upstream's text and Retry-After", answer: textAnswer },
  { second: "carries a body over the response cap", answer: overCapAnswer },
];

const upstreamTextCells = UPSTREAM_TEXT_SCENES.flatMap((scene) =>
  TRANSPORTS.map((transport) => ({ ...scene, ...transport })),
);

describe("upstream 421 at the real boundary — what the upstream wrote", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it.each(upstreamTextCells)(
    "$transport call, the second 421 $second: the consumer gets only the gateway's 502",
    async ({ stream, answer }) => {
      const scene = await startScene([endedAnswer, answer]);
      const pending = scene.send(stream);

      try {
        const response = await withinDeadline(
          pending,
          UPSTREAM_CLOSE_DEADLINE_MS,
          "the gateway did not decide the 421 at the response head: the consumer got no answer before the deadline",
        );

        expect(
          scene.sends.map((sent) => sent.complete),
          "the scene needs two complete requests at the upstream",
        ).toStrictEqual([true, true]);
        expect(
          {
            status: response.statusCode,
            body: JSON.parse(response.payload) as unknown,
          },
          "a 421 is answered with the gateway's own 502, whatever the upstream wrote in it",
        ).toStrictEqual({ status: 502, body: SANITIZED_MISDIRECTED_BODY });
        expect(
          Object.keys(response.headers).sort(),
          "the answer carries the gateway's own headers and no header of the upstream, Retry-After included",
        ).toStrictEqual([
          "connection",
          "content-length",
          "content-type",
          "date",
          "x-gateway-error-class",
        ]);
        expect(
          scene.votes,
          "a 421 counts toward the breaker, once, whatever its body",
        ).toStrictEqual(["FAILURE"]);
        expect(
          scene.capture.byEvent("req_complete").map((line) => line.terminal),
          "the request ends as UPSTREAM_MISDIRECTED, never as a response too large",
        ).toStrictEqual(["UPSTREAM_MISDIRECTED"]);
        // A net, not the ruler: the exact body above is the ruler.
        expect(
          response.payload.includes(BODY_CANARY),
          "net: the upstream's text never reaches the consumer",
        ).toBe(false);
      } finally {
        await scene.close(pending);
      }
    },
  );
});

describe("upstream 421 at the real boundary — a 2xx on the second send", () => {
  it.each(TRANSPORTS)(
    "$transport call: a 421 then a 2xx is a success with one attempt, and the upstream received two requests",
    async ({ stream }) => {
      const scene = await startScene([endedAnswer, successAnswer(stream)]);
      const pending = scene.send(stream);

      try {
        const response = await withinDeadline(
          pending,
          UPSTREAM_CLOSE_DEADLINE_MS,
          "the gateway did not answer a 421 followed by a 2xx before the deadline",
        );

        expect(
          scene.sends.map((sent) => sent.complete),
          "the runtime sent the request twice: the upstream received two complete requests",
        ).toStrictEqual([true, true]);
        expect(
          response.statusCode,
          "the consumer receives the 2xx of the second send: the gateway never sees the first 421",
        ).toBe(200);
        expect(
          stream
            ? response.payload
            : (JSON.parse(response.payload) as unknown),
          "the consumer receives the upstream's success as it came",
        ).toStrictEqual(stream ? CONTENT_FRAME + DONE_FRAME : COMPLETION);
        expect(
          scene.votes,
          "a 421 followed by a 2xx is a success like any other",
        ).toStrictEqual(["SUCCESS"]);
        const ending = scene.capture.byEvent(
          stream ? "stream_done" : "req_complete",
        );
        expect(
          ending.map((line) => line.attempts),
          "attempts counts the gateway's attempts: one fetch call, although the upstream received two requests",
        ).toStrictEqual([1]);
      } finally {
        await scene.close(pending);
      }
    },
  );
});

const UNHANDLED_EXCEPTION_BODY = {
  error: {
    message: "internal server error",
    type: "internal_error",
    code: "unhandled_exception",
  },
};

// An accepted residual, watched and not fixed. When the first 421 has not
// ended, the runtime cancels the whole fetch before its second send: that send
// carries no body and fetch rejects with a code that does not say a 421
// happened. The gateway answers it as the unrecognized rejection it is. A red
// row here means that the runtime changed, and the residual is decided again.
describe("upstream 421 at the real boundary — a first 421 that has not ended", () => {
  it.each(TRANSPORTS)(
    "$transport call: fetch rejects before the adapter sees a status, and the consumer gets the error handler's 500",
    async ({ stream }) => {
      const scene = await startScene([openAnswer, endedAnswer]);
      const pending = scene.send(stream);

      try {
        const response = await withinDeadline(
          pending,
          UPSTREAM_CLOSE_DEADLINE_MS,
          "the gateway did not answer a first 421 that has not ended before the deadline",
        );

        // fetch rejects before the second request reaches the upstream, so
        // the cell waits for it.
        const twoCompleteSends = async (): Promise<void> => {
          while (scene.sends.filter((sent) => sent.complete).length < 2) {
            await new Promise<void>((resolve) => {
              setImmediate(resolve);
            });
          }
        };
        await withinDeadline(
          twoCompleteSends(),
          UPSTREAM_CLOSE_DEADLINE_MS,
          "the runtime did not send the request a second time",
        );
        expect(
          scene.sends.map((sent) => sent.bodyBytes > 0),
          "the first request carried the body, the second one none",
        ).toStrictEqual([true, false]);
        expect(
          {
            status: response.statusCode,
            errorClass: response.headers["x-gateway-error-class"],
            body: JSON.parse(response.payload) as unknown,
          },
          "the consumer gets the error handler's 500: the gateway never saw a 421",
        ).toStrictEqual({
          status: 500,
          errorClass: "gateway-fault",
          body: UNHANDLED_EXCEPTION_BODY,
        });
        expect(
          scene.votes,
          "an unrecognized rejection proves nothing about the upstream: one INCONCLUSIVE vote",
        ).toStrictEqual(["INCONCLUSIVE"]);
        expect(
          scene.capture.byEvent("req_complete"),
          "the request writes no req_complete",
        ).toStrictEqual([]);
        expect(
          scene.capture.logs
            .filter((line) => line.cause_code !== undefined && line.cause_code !== null)
            .map((line) => line.cause_code),
          "the runtime's rejection carries the content-length mismatch code, which names no 421",
        ).toStrictEqual(["UND_ERR_REQ_CONTENT_LENGTH_MISMATCH"]);
      } finally {
        await scene.close(pending);
      }
    },
  );
});
