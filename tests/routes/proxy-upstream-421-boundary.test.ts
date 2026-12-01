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

// The head and the first bytes of a body that never ends. Only the gateway
// releasing the body can close this connection.
const openAnswer: Answer = (res) => {
  res.writeHead(421, { "content-type": "application/json" });
  res.write('{"error":');
};

type Send = {
  complete: boolean;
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
      closed: new Promise<boolean>((resolve) => {
        res.on("close", () => {
          resolve(res.writableFinished);
        });
      }),
    };
    sends.push(send);
    res.on("error", () => {});
    req.resume();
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
