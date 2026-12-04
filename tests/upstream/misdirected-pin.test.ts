import http from "node:http";
import { describe, expect, it } from "vitest";
import {
  createOpenAIClient,
  type OpenAIClient,
} from "../../src/upstream/openai.js";
import { listenEphemeral } from "../helpers/ephemeral-server.js";
import {
  UPSTREAM_CLOSE_DEADLINE_MS,
  withinDeadline,
} from "../helpers/streaming-seams.js";

// CONTRACT PIN — what a 421 from the configured endpoint becomes, on the real
// adapter and the runtime's own fetch. When the body can be re-read, the
// runtime re-sends a request that was answered 421, once and on its own,
// inside a single fetch call. The gateway accepted that re-send and decided
// how it treats a 421 from the count pinned here: the status the adapter sees
// has already been refused twice. If a runtime bump changes the number of
// sends, this file fails before that decision is silently wrong.
//
// The control arm proves the apparatus: the same scene with a neighbouring
// status reaches the upstream once and keeps its recognition.

const silentLog = { error: () => {}, info: () => {} };
const reqBody = { model: "gpt-4o", messages: [{ role: "user", content: "hi" }] };

// The exact text each call puts on the wire, written out so the expected body
// is not computed by the serialization under test.
const BUFFERED_BODY_TEXT =
  '{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}';
const STREAMING_BODY_TEXT =
  '{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}],"stream":true}';

const MISDIRECTED_RESPONSE_BODY = '{"error":{"message":"misdirected"}}';
const CONTROL_RESPONSE_BODY_RAW = '{"error":{"message":"unprocessable"}}';

// A rejected call becomes a value, so a cell that fails names its own rule
// instead of the runtime's error.
const settled = (call: Promise<unknown>): Promise<unknown> =>
  call.then(
    (outcome) => outcome,
    (error: unknown) => `rejected: ${String(error)}`,
  );

const adapterCalls = [
  {
    call: "buffered",
    sentBody: BUFFERED_BODY_TEXT,
    run: (client: OpenAIClient, signal: AbortSignal): Promise<unknown> =>
      settled(client.buffered(reqBody, signal, silentLog)),
  },
  {
    call: "streaming",
    sentBody: STREAMING_BODY_TEXT,
    run: (client: OpenAIClient, signal: AbortSignal): Promise<unknown> =>
      settled(client.streaming({ ...reqBody, stream: true }, signal, silentLog)),
  },
];

const ROWS = [
  {
    status: 421,
    responseBody: MISDIRECTED_RESPONSE_BODY,
    outcome: {
      kind: "upstream_misdirected",
      status: 421,
    },
    outcomeRule:
      "a 421 is recognized by its status as its own outcome, carrying no body",
    requests: 2,
  },
  {
    status: 422,
    responseBody: CONTROL_RESPONSE_BODY_RAW,
    outcome: {
      kind: "upstream_error",
      status: 422,
      body_raw: CONTROL_RESPONSE_BODY_RAW,
    },
    outcomeRule: "control: a neighbouring status keeps its recognition",
    requests: 1,
  },
];

const rowsOnBothCalls = adapterCalls.flatMap((adapterCall) =>
  ROWS.map((row) => ({ ...adapterCall, ...row })),
);

type ReceivedRequest = {
  body: string;
  authorization: string | undefined;
  complete: boolean;
};

describe("contract pin — a 421 from the configured endpoint, real adapter and runtime fetch", () => {
  it.each(rowsOnBothCalls)(
    "a $status on the $call call reaches the upstream as $requests complete request(s)",
    async ({
      run,
      sentBody,
      status,
      responseBody,
      outcome,
      outcomeRule,
      requests,
    }) => {
      const countRule = `Node ${process.version}: HTTP ${status} must reach the upstream as exactly ${requests} complete request(s). The gateway's handling of a 421 was decided on the runtime's single re-send`;

      // fetch can settle before the upstream has received every send: a
      // runtime that re-sends without the body rejects at once. The cell reads
      // the sends only after the expected count arrived, so such a re-send
      // fails on its body and not as a missing send.
      let markExpectedSendsReceived = (): void => {};
      const expectedSendsReceived = new Promise<void>((resolve) => {
        markExpectedSendsReceived = resolve;
      });

      const receivedRequests: ReceivedRequest[] = [];
      const server = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (chunk: Buffer) => {
          chunks.push(chunk);
        });
        req.on("end", () => {
          receivedRequests.push({
            body: Buffer.concat(chunks).toString("utf8"),
            authorization: req.headers.authorization,
            complete: req.complete,
          });
          if (receivedRequests.length >= requests) {
            markExpectedSendsReceived();
          }
          res.writeHead(status, { "content-type": "application/json" });
          res.end(responseBody);
        });
      });
      const upstream = await listenEphemeral(server);

      try {
        const client = createOpenAIClient({
          apiKey: "deployment-key",
          baseURL: `http://127.0.0.1:${upstream.port}`,
        });

        const result = await run(client, new AbortController().signal);
        await withinDeadline(
          expectedSendsReceived,
          UPSTREAM_CLOSE_DEADLINE_MS,
          countRule,
        );

        expect(receivedRequests, countRule).toHaveLength(requests);

        for (const request of receivedRequests) {
          expect(
            request.body,
            "every send carries the whole request body",
          ).toBe(sentBody);
          expect(
            request.authorization,
            "every send carries the deployment credential",
          ).toBe("Bearer deployment-key");
          expect(request.complete, "every send is a complete request").toBe(
            true,
          );
        }

        expect(result, outcomeRule).toEqual(outcome);
      } finally {
        server.closeAllConnections();
        await upstream.close();
      }
    },
  );
});
