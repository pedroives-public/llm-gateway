import type { FastifyError, FastifyPluginAsync } from "fastify";
import type { CircuitBreaker } from "../reliability/circuit-breaker.js";
import type { ErrorOutcome, Outcome } from "../upstream/outcome.js";
import {
  resolveRejection,
  extractErrName,
  type Logger,
} from "../upstream/rejection.js";
import {
  emitReqStart,
  emitReqComplete,
  emitReqRejected,
  wasColdStart,
  type ErrorClass,
  emitOperationalAlert,
  alertFor,
  type MinLogger,
  emitStreamFirstToken,
} from "../observability/events.js";
import { retry } from "../reliability/retry.js";
import {
  armWallClockTimeout,
  armTotalDurationTimeout,
  type ArmedTimeout,
  type TotalDurationTimeout,
} from "../reliability/timeouts.js";
import { classify } from "../upstream/classify.js";
import {
  isAcceptedStream,
  type AttemptResult,
  type StreamingAdapter,
  cancelStream,
} from "../upstream/stream.js";
import {
  createSseFrameReader,
  type SseFrame,
} from "../upstream/sse-frame-reader.js";
import { STREAM_TOTAL_DURATION_MS } from "../config.js";
import {
  finishClientGoneBeforeFirstFrame,
  finishFirstFrameFault,
  finishTotalTimeout,
  isTotalTimeout,
  type FirstFrameFaultContext,
} from "./proxy-first-frame.js";
import {
  bodyForErrorOutcome,
  decideErrorTerminal,
  deriveRetryDisposition,
  isSanitizedUpstreamTerminal,
  terminalForErrorOutcome,
  upstreamStatusForErrorOutcome,
} from "./proxy-error-outcome.js";
import { sendProxyError } from "./proxy-error-handler.js";
import {
  runPostLoop,
  type PostLoopContext,
} from "./proxy-streaming-post-loop.js";
import { forwardUntilTerminal } from "./proxy-streaming-loop.js";
import { observeClientDeparture } from "./proxy-client-departure.js";
import type { PlanTier } from "../db/schema.js";

const WALL_CLOCK_MS = 30_000;

// Largest request body accepted: 200,000 input tokens at 5 bytes per token,
// the highest ratio observed, plus one 224 KiB step of tool results, rounded
// up to 1.5 MiB. The 343,488 bytes of rounding cover denser text and larger
// steps. ADMISSION_CAPACITY_POST_AUTH in config.ts is sized for a body of this
// size, so the two move together.
export const BODY_LIMIT_BYTES = 1_572_864;

const MAX_OUTPUT_TOKENS_CAP = 16_384;

// Longest model name the body may carry. The allowlist's refusal repeats the
// requested model, so with no limit the answer grows with whatever text a
// client sends: a 262,009-byte model came back in a 785,988-byte answer
// (measured 2026-11-16). The longest name on any plan's list has 12
// characters. 256 leaves room for any real model name and keeps the largest
// refusal under 2 KiB.
const MAX_MODEL_NAME_LENGTH = 256;

// Models each plan may request. A plan holds every model of the plan below
// it. Each list is ordered by model family, oldest first, and the refusal
// message shows it in that order. A model enters a list only after it
// answered a request that carries tools on Chat Completions (measured
// 2026-11-16, and 2026-12-03 for gpt-6-luna). gpt-5.6-luna and gpt-6-luna do
// so only when the request sets reasoning_effort to "none", a setting left to
// the client.
const AVAILABLE_MODELS: Record<PlanTier, readonly string[]> = {
  free: ["gpt-4o-mini"],
  pro: ["gpt-4o-mini", "gpt-5-mini", "gpt-5.6-luna", "gpt-6-luna"],
  enterprise: [
    "gpt-4o-mini",
    "gpt-4.1",
    "gpt-5-mini",
    "gpt-5.1",
    "gpt-5.2",
    "gpt-5.6-luna",
    "gpt-6-luna",
  ],
};

export interface ChatCompletionsBody {
  model: string;
  messages: unknown[];
  // `true` is reachable only when the streaming flag is ON; with the flag OFF
  // the schema rejects it before the handler runs.
  stream?: boolean;
  [key: string]: unknown;
}

// DI seam: app.ts injects the real breaker + OpenAI client; tests inject fakes.
// The client returns an Outcome, so it composes directly under retry().
export interface ProxyRouteOptions {
  breaker: CircuitBreaker;
  // Boot-time streaming flag, read once by config validation. It reaches the
  // route only through this option: the route never reads process.env, so no
  // request can influence which path it takes. Omitted means OFF, the same
  // fail-closed default as an unset environment variable.
  streamingEnabled?: boolean;
  upstreamBuffered: (
    body: ChatCompletionsBody,
    signal: AbortSignal,
    log: Logger & MinLogger,
  ) => Promise<Outcome>;
  upstreamStreaming?: (
    body: ChatCompletionsBody,
    signal: AbortSignal,
    log: Logger & MinLogger,
  ) => Promise<StreamingAdapter>;
}

const chatCompletionsBodySchema = {
  type: "object",
  required: ["model", "messages"],
  properties: {
    model: { type: "string", minLength: 1, maxLength: MAX_MODEL_NAME_LENGTH },
    messages: { type: "array", minItems: 1 },
    // Flag-OFF form: reject stream:true at the schema, before it can reach the
    // breaker or the upstream. The flag-ON form drops the `const`.
    stream: { type: "boolean", const: false },
    // Cost cap: a client may send either field, and whichever it sends sets
    // the output limit forwarded upstream, so both carry the same ceiling on
    // purpose. Capping only one leaves the other as a bypass.
    max_tokens: { type: "integer", minimum: 1, maximum: MAX_OUTPUT_TOKENS_CAP },
    max_completion_tokens: {
      type: "integer",
      minimum: 1,
      maximum: MAX_OUTPUT_TOKENS_CAP,
    },
    // n (choice count) stays 1 in V1: each extra choice multiplies the output cost
    n: { type: "integer", const: 1 },
  },
  additionalProperties: true,
};

// Called once per route registration, never per request. The ON form is a copy:
// the shared OFF schema is never mutated, so two apps in one process can hold
// different flag states. Overriding `stream` in place keeps it ahead of `n`,
// and that order is load-bearing: Ajv stops at the first violation and
// deriveValidationRejection reads only validation[0].
function buildChatCompletionsBodySchema(streamingEnabled: boolean) {
  if (streamingEnabled) {
    return {
      ...chatCompletionsBodySchema,
      properties: {
        ...chatCompletionsBodySchema.properties,
        stream: { type: "boolean" },
      },
    };
  }
  return chatCompletionsBodySchema;
}

function resolveStreamingUpstream(
  enabled: boolean,
  upstream: ProxyRouteOptions["upstreamStreaming"],
): NonNullable<ProxyRouteOptions["upstreamStreaming"]> {
  if (upstream !== undefined) {
    return upstream;
  }

  if (enabled) {
    throw new Error(
      "Streaming is enabled but no upstreamStreaming function was provided to the proxy route",
    );
  }

  return async () => {
    throw new Error(
      "Streaming was requested without the streaming flag enabled on the route",
    );
  };
}

export const proxyRoute: FastifyPluginAsync<ProxyRouteOptions> = async (
  fastify,
  opts,
) => {
  // Error desk for Fastify-generated faults only. Upstream faults are shaped
  // inline by the handler and never reach here; the lone exception is the
  // re-thrown unrecognized upstream rejection, which lands as 500 gateway-fault.
  fastify.setErrorHandler<FastifyError>((error, request, reply) => {
    sendProxyError(error, request, reply);
  });

  const streamingEnabled = opts.streamingEnabled ?? false;
  const streamingUpstream = resolveStreamingUpstream(
    streamingEnabled,
    opts.upstreamStreaming,
  );

  fastify.post<{ Body: ChatCompletionsBody }>(
    "/v1/chat/completions",
    {
      bodyLimit: BODY_LIMIT_BYTES,
      schema: { body: buildChatCompletionsBodySchema(streamingEnabled) },
    },
    async (request, reply) => {
      // Identity guard: missing tenant/plan is an auth misconfiguration, not a
      // client error — refuse before any upstream call.
      if (request.tenantId === null || request.planTier === null) {
        reply.code(500).header("x-gateway-error-class", "gateway-fault");
        return {
          error: {
            message: "internal server error",
            type: "internal_error",
            code: "unhandled_exception",
          },
        };
      }

      const allowedModels = AVAILABLE_MODELS[request.planTier];
      if (!allowedModels.includes(request.body.model)) {
        emitReqRejected(request.log, {
          req_id: request.reqId,
          tenant_id: request.tenantId,
          route: request.routeOptions.url,
          reason: "model_not_allowed",
          status: 403,
        });

        reply.code(403).header("x-gateway-error-class", "client-fault");
        return {
          error: {
            message: `gateway: model '${request.body.model}' is not allowed for tier '${request.planTier}'. Allowed: ${allowedModels.join(", ")}`,
            type: "permission_error",
            code: "model_not_allowed",
          },
        };
      }

      const wasCold = wasColdStart();

      emitReqStart(request.log, {
        req_id: request.reqId,
        route: "/v1/chat/completions",
        tenant_id: request.tenantId,
        plan_tier: request.planTier,
        stream: request.body.stream ?? false,
        idempotency_key_present:
          request.headers["idempotency-key"] !== undefined,
        was_cold_start: wasCold,
      });

      const requestStartedAt = Date.now();
      const admission = opts.breaker.tryAcquire();

      if (admission.kind === "FAST_FAIL") {
        const status = 503;
        const errorClass: ErrorClass = "upstream-retry-exhausted";
        const durationMs = Date.now() - requestStartedAt;

        emitReqComplete(request.log, {
          req_id: request.reqId,
          status,
          error_class: errorClass,
          stream: request.body.stream ?? false,
          duration_ms: durationMs,
          upstream_duration_ms: 0,
          gateway_overhead_ms: durationMs,
          attempts: 0,
          retry_disposition: "ineligible",
          terminal: "FAST_FAIL",
        });

        reply.code(status).header("x-gateway-error-class", errorClass);
        return {
          error: {
            message: "Service temporarily unavailable",
            type: "service_unavailable",
            code: "circuit_breaker_open",
          },
        };
      }

      const armedAt = Date.now();
      let terminalDecided = false;
      let timeout: ArmedTimeout | TotalDurationTimeout;
      let abortForTerminalAfterDecision:
        | TotalDurationTimeout["abortForTerminalAfterDecision"]
        | undefined;

      if (request.body.stream === true) {
        const streamingTimeout = armTotalDurationTimeout(
          armedAt + STREAM_TOTAL_DURATION_MS,
          () => terminalDecided,
        );

        observeClientDeparture(
          reply.raw,
          streamingTimeout.abortForClientGoneIfUndecided,
        );

        abortForTerminalAfterDecision =
          streamingTimeout.abortForTerminalAfterDecision;
        timeout = streamingTimeout;
      } else {
        timeout = armWallClockTimeout(WALL_CLOCK_MS);
      }
      const deadlineAt =
        request.body.stream === true
          ? armedAt + STREAM_TOTAL_DURATION_MS
          : armedAt + WALL_CLOCK_MS;

      let attempts = 0;
      let upstreamDurationMs = 0;
      let attemptStartedAt = requestStartedAt;

      // The upstream is sent one output-limit field, max_completion_tokens:
      // newer models refuse the max_tokens name, and every model measured
      // accepts the newer one. Its value is the client's
      // max_completion_tokens, else the client's max_tokens, else the cap, so
      // an omitted limit never reaches the upstream uncapped. A schema
      // maximum only fires on a present field, which is why the cap is added
      // here.
      const { max_tokens, max_completion_tokens, ...bodyWithoutSpendFields } =
        request.body;

      const forwardedBody = {
        ...bodyWithoutSpendFields,
        max_completion_tokens:
          max_completion_tokens ?? max_tokens ?? MAX_OUTPUT_TOKENS_CAP,
      };

      const upstreamLog = request.log.child({ req_id: request.reqId });
      const callUpstream = async (): Promise<AttemptResult> => {
        attempts += 1;
        attemptStartedAt = Date.now();

        const upstream =
          request.body.stream === true
            ? streamingUpstream
            : opts.upstreamBuffered;

        try {
          return await upstream(forwardedBody, timeout.signal, upstreamLog);
        } finally {
          upstreamDurationMs += Date.now() - attemptStartedAt;
        }
      };

      try {
        let outcome: AttemptResult;
        try {
          outcome = await retry(callUpstream, {
            signal: timeout.signal,
            deadlineAt,
            // No byte reaches the client before the accepted stream is classified.
            // The first-frame commit happens after retry has already finished.
            firstByteFlushed: () => false,
          });
        } catch (error) {
          if (request.body.stream === true && reply.raw.destroyed) {
            if (abortForTerminalAfterDecision === undefined) {
              throw new Error(
                "a streaming request reached a client-gone terminal without a streaming deadline",
                { cause: error },
              );
            }

            terminalDecided = true;

            return finishClientGoneBeforeFirstFrame({
              abortForTerminalAfterDecision,
              attempts,
              requestStartedAt,
              upstreamDurationMs,
              request: {
                log: request.log,
                reqId: request.reqId,
              },
              reply,
              signal: timeout.signal,
              upstreamLog,
              breaker: opts.breaker,
            });
          }

          terminalDecided = true;
          opts.breaker.recordResult("INCONCLUSIVE");
          throw error;
        }

        if (request.body.stream === true && reply.raw.destroyed) {
          if (abortForTerminalAfterDecision === undefined) {
            throw new Error(
              "a streaming request reached a client-gone terminal without a streaming deadline",
            );
          }

          terminalDecided = true;

          return finishClientGoneBeforeFirstFrame({
            abortForTerminalAfterDecision,
            acceptedStream: isAcceptedStream(outcome) ? outcome : undefined,
            outcome,
            attempts,
            requestStartedAt,
            upstreamDurationMs,
            request: {
              log: request.log,
              reqId: request.reqId,
            },
            reply,
            signal: timeout.signal,
            upstreamLog,
            breaker: opts.breaker,
          });
        }

        const durationMs = Date.now() - requestStartedAt;
        const gatewayOverheadMs = Math.max(0, durationMs - upstreamDurationMs);

        if (isTotalTimeout(request.body.stream, deadlineAt, timeout.signal)) {
          terminalDecided = true;

          return finishTotalTimeout({
            acceptedStream: isAcceptedStream(outcome) ? outcome : undefined,
            outcome,
            attempts,
            requestStartedAt,
            upstreamDurationMs,
            request: {
              log: request.log,
              reqId: request.reqId,
            },
            reply,
            signal: timeout.signal,
            upstreamLog,
            breaker: opts.breaker,
          });
        }

        if (isAcceptedStream(outcome)) {
          // Only a stream: true request reaches the streaming upstream, the one
          // source of an accepted stream, so the terminal abort capability is
          // armed here; its absence is a wiring defect, raised before any byte
          // reaches the client.
          if (abortForTerminalAfterDecision === undefined) {
            throw new Error(
              "an accepted stream reached a request without a streaming deadline",
            );
          }

          const stream = outcome;
          const nextFrame = createSseFrameReader(stream.reader);
          let firstFrame: SseFrame | undefined;
          let readError: ErrorOutcome | undefined;

          try {
            firstFrame = await nextFrame();
            while (firstFrame.kind === "frame" && firstFrame.data === null) {
              firstFrame = await nextFrame();
            }
          } catch (error) {
            if (request.body.stream === true && reply.raw.destroyed) {
              terminalDecided = true;

              return finishClientGoneBeforeFirstFrame({
                abortForTerminalAfterDecision,
                acceptedStream: stream,
                outcome: stream,
                attempts,
                requestStartedAt,
                upstreamDurationMs,
                request: {
                  log: request.log,
                  reqId: request.reqId,
                },
                reply,
                signal: timeout.signal,
                upstreamLog,
                breaker: opts.breaker,
              });
            }

            if (
              isTotalTimeout(request.body.stream, deadlineAt, timeout.signal)
            ) {
              terminalDecided = true;

              return finishTotalTimeout({
                acceptedStream: stream,
                outcome: stream,
                attempts,
                requestStartedAt,
                upstreamDurationMs,
                request: {
                  log: request.log,
                  reqId: request.reqId,
                },
                reply,
                signal: timeout.signal,
                upstreamLog,
                breaker: opts.breaker,
              });
            }

            try {
              readError = resolveRejection(error, timeout.signal, upstreamLog);
            } catch (unrecognized) {
              terminalDecided = true;

              try {
                opts.breaker.recordResult("INCONCLUSIVE");
              } finally {
                await cancelStream(stream.reader, upstreamLog, "proxy_route");
              }

              const terminalDurationMs = Date.now() - requestStartedAt;
              const terminalGatewayOverheadMs = Math.max(
                0,
                terminalDurationMs - upstreamDurationMs,
              );

              emitReqComplete(request.log, {
                req_id: request.reqId,
                status: 500,
                error_class: "gateway-fault",
                stream: true,
                attempts,
                duration_ms: terminalDurationMs,
                upstream_duration_ms: upstreamDurationMs,
                gateway_overhead_ms: terminalGatewayOverheadMs,
                retry_disposition: deriveRetryDisposition(
                  attempts,
                  stream,
                  timeout.signal,
                ),
                terminal: "UNRECOGNIZED_REJECTION",
              });

              throw unrecognized;
            }
          }

          const faultContext: FirstFrameFaultContext = {
            acceptedStream: stream,
            outcome: stream,
            attempts,
            requestStartedAt,
            upstreamDurationMs,
            request: { log: request.log, reqId: request.reqId },
            reply,
            signal: timeout.signal,
            upstreamLog,
            breaker: opts.breaker,
          };

          const postLoop: PostLoopContext = {
            log: request.log,
            reqId: request.reqId,
            requestStartedAt,
            upstreamDurationMs,
            attempts,
            clearDeadline: () => timeout.clear(),
            breaker: opts.breaker,
            releaseSlot: request.releaseSlot,
            reader: stream.reader,
            upstreamLog,
          };

          if (request.body.stream === true && reply.raw.destroyed) {
            terminalDecided = true;

            return finishClientGoneBeforeFirstFrame({
              abortForTerminalAfterDecision,
              acceptedStream: stream,
              outcome: stream,
              attempts,
              requestStartedAt,
              upstreamDurationMs,
              request: {
                log: request.log,
                reqId: request.reqId,
              },
              reply,
              signal: timeout.signal,
              upstreamLog,
              breaker: opts.breaker,
            });
          }

          if (isTotalTimeout(request.body.stream, deadlineAt, timeout.signal)) {
            terminalDecided = true;

            return finishTotalTimeout(faultContext);
          }

          if (readError !== undefined) {
            outcome = readError;
          } else if (firstFrame !== undefined) {
            if (firstFrame.kind !== "frame") {
              const terminal =
                firstFrame.kind === "cap"
                  ? "PARSER_BUFFER_CAP"
                  : "UPSTREAM_EOF_BEFORE_FIRST_FRAME";

              terminalDecided = true;

              return finishFirstFrameFault(faultContext, terminal);
            }

            if (firstFrame.data !== null && firstFrame.data !== "[DONE]") {
              try {
                JSON.parse(firstFrame.data);
              } catch {
                terminalDecided = true;

                return finishFirstFrameFault(
                  faultContext,
                  "FIRST_FRAME_NOT_JSON",
                );
              }
            }

            if (firstFrame.data === "[DONE]") {
              terminalDecided = true;
              reply.hijack();
              reply.raw.writeHead(200, {
                "content-type": "text/event-stream",
                "cache-control": "no-cache",
                connection: "keep-alive",
              });

              // As in the forwarding loop's [DONE], the terminal stays DONE
              // whatever the response does next: a failed write or end()
              // leaves its own line, and the post-loop still runs.
              try {
                reply.raw.write(firstFrame.bytes);
              } catch (error) {
                upstreamLog.error(
                  { err_name: extractErrName(error) },
                  "STREAM_TERMINAL_WRITE_FAILED",
                );
              }

              try {
                reply.raw.end();
              } catch (error) {
                upstreamLog.error(
                  { err_name: extractErrName(error) },
                  "STREAM_TERMINAL_END_FAILED",
                );
              }

              runPostLoop(postLoop, {
                terminal: "DONE",
                breakerOutcome: "SUCCESS",
                completed: true,
                errorClass: null,
              });

              return;
            }

            reply.hijack();
            reply.raw.writeHead(200, {
              "content-type": "text/event-stream",
              "cache-control": "no-cache",
              connection: "keep-alive",
            });
            reply.raw.write(firstFrame.bytes);

            emitStreamFirstToken(request.log, {
              req_id: request.reqId,
              ttft_ms: Date.now() - attemptStartedAt,
              was_cold_start: wasCold,
            });

            await forwardUntilTerminal({
              nextFrame,
              raw: reply.raw,
              signal: timeout.signal,
              deadlineAt,
              log: request.log,
              reqId: request.reqId,
              upstreamLog,
              decideTerminal: () => {
                terminalDecided = true;
              },
              postLoop,
              abortForTerminalAfterDecision,
            });

            return;
          }
        }

        if (!isAcceptedStream(outcome)) {
          terminalDecided = true;

          if (outcome.kind === "ok") {
            opts.breaker.recordResult("SUCCESS");
            emitReqComplete(request.log, {
              req_id: request.reqId,
              status: outcome.status,
              error_class: null,
              stream: request.body.stream ?? false,
              duration_ms: durationMs,
              upstream_duration_ms: upstreamDurationMs,
              gateway_overhead_ms: gatewayOverheadMs,
              attempts,
              retry_disposition: deriveRetryDisposition(
                attempts,
                outcome,
                timeout.signal,
              ),
            });

            reply.code(outcome.status);
            return outcome.body_parsed;
          }

          const classification = classify(outcome, request.log, request.reqId);
          const retryDisposition = deriveRetryDisposition(
            attempts,
            outcome,
            timeout.signal,
          );

          // recordResult uses the policy's delta, not classify's raw delta, in the
          // same synchronous stretch — no await between deciding and recording.
          const terminal = decideErrorTerminal(
            classification,
            retryDisposition,
            outcome,
          );
          opts.breaker.recordResult(
            terminal.breaker_delta === 1 ? "FAILURE" : "INCONCLUSIVE",
          );

          const alert = alertFor(terminal.error_class);
          if (alert !== null) {
            emitOperationalAlert(request.log, alert, { req_id: request.reqId });
          }

          const reqCompleteTerminal = terminalForErrorOutcome(
            outcome,
            terminal.error_class,
          );

          emitReqComplete(request.log, {
            req_id: request.reqId,
            status: terminal.status,
            error_class: terminal.error_class,
            stream: request.body.stream ?? false,
            duration_ms: durationMs,
            upstream_duration_ms: upstreamDurationMs,
            gateway_overhead_ms: gatewayOverheadMs,
            attempts,
            retry_disposition: retryDisposition,
            terminal: reqCompleteTerminal,
            upstream_status: upstreamStatusForErrorOutcome(outcome),
          });

          reply
            .code(terminal.status)
            .header("x-gateway-error-class", terminal.error_class);

          // Sanitized terminals never pass through: the upstream condition is the
          // deployment operator's own (credentials, access, quota), so the
          // upstream's body and headers (Retry-After included) are replaced by
          // the deterministic terminal below.
          if (
            outcome.kind === "upstream_error" &&
            !isSanitizedUpstreamTerminal(terminal.error_class)
          ) {
            if (outcome.retry_after !== undefined) {
              reply.header("retry-after", outcome.retry_after);
            }
            return outcome.body_raw;
          }

          return bodyForErrorOutcome(outcome, terminal.error_class);
        }
      } finally {
        timeout.clear();
      }
    },
  );
};
