import { classify } from "../../src/upstream/classify.js";
import { describe, it, expect, vi } from "vitest";

const makeLog = () => ({ error: vi.fn() });
describe("classify", () => {
  it("classifies an upstream 4xx as client-fault, non-retryable, no breaker delta", () => {
    const expected = {
      error_class: "client-fault",
      breaker_delta: 0,
    };

    const result = classify(
      {
        kind: "upstream_error",
        status: 400,
        body_raw: "",
      },
      makeLog(),
      "req-1",
    );
    expect(result).toEqual(expected);
  });

  it("classifies an upstream 401 as upstream-auth-failure, breaker delta 1 (deployment credential rejected)", () => {
    const expected = {
      error_class: "upstream-auth-failure",
      breaker_delta: 1,
    };

    const result = classify(
      {
        kind: "upstream_error",
        status: 401,
        body_raw: "",
      },
      makeLog(),
      "req-1",
    );
    expect(result).toEqual(expected);
  });

  it("classifies an upstream 403 as upstream-access-denied, breaker delta 0 (consumer-influencible)", () => {
    const expected = {
      error_class: "upstream-access-denied",
      breaker_delta: 0,
    };

    const result = classify(
      {
        kind: "upstream_error",
        status: 403,
        body_raw: "",
      },
      makeLog(),
      "req-1",
    );
    expect(result).toEqual(expected);
  });

  it("classifies a 404 as client-fault too — the 4xx arm is not anchored to 400 alone", () => {
    const expected = {
      error_class: "client-fault",
      breaker_delta: 0,
    };

    const result = classify(
      {
        kind: "upstream_error",
        status: 404,
        body_raw: "",
      },
      makeLog(),
      "req-1",
    );
    expect(result).toEqual(expected);
  });

  it("classifies a 2xx with an undecodable body as upstream-fault, non-retryable, breaker delta 1", () => {
    const log = makeLog();
    const expected = {
      error_class: "upstream-fault",
      breaker_delta: 1,
    };

    const result = classify(
      { kind: "undecodable", undecodable_kind: "unparsable_body" },
      log,
      "req-1",
    );
    expect(result).toEqual(expected);
    expect(log.error).toHaveBeenCalledWith({
      req_id: "req-1",
      cause_code: null,
      cause_name: null,
    });
  });

  it("classifies an upstream 3xx as upstream-redirect-blocked, breaker delta 1 (certain failure until config changes)", () => {
    const log = makeLog();

    const result = classify({ kind: "upstream_3xx", status: 304 }, log, "req-1");

    expect(
      result,
      "every 3xx fails with certainty until the endpoint config changes, so it counts toward the breaker",
    ).toEqual({
      error_class: "upstream-redirect-blocked",
      breaker_delta: 1,
    });
    expect(log.error, "every upstream failure writes exactly one cause line").toHaveBeenCalledTimes(1);
    expect(log.error, "every upstream failure writes one cause line; an answer with no transport cause carries nulls").toHaveBeenCalledWith({
      req_id: "req-1",
      cause_code: null,
      cause_name: null,
    });
  });

  it("classifies an upstream 421 as upstream-fault, breaker delta 1, with exactly one cause line", () => {
    const log = makeLog();

    const result = classify(
      { kind: "upstream_misdirected", status: 421 },
      log,
      "req-1",
    );

    expect(
      result,
      "a 421 already survived a second send on a new connection, so it counts toward the breaker",
    ).toEqual({
      error_class: "upstream-fault",
      breaker_delta: 1,
    });
    expect(
      log.error.mock.calls,
      "a 421 writes exactly one cause line, and with no transport cause both fields are null",
    ).toStrictEqual([
      [{ req_id: "req-1", cause_code: null, cause_name: null }],
    ]);
  });

  it("classifies an upstream 5xx as retryable, terminal-class upstream-retry-exhausted, breaker delta 1", () => {
    const expected = {
      error_class: "upstream-retry-exhausted",
      breaker_delta: 1,
    };

    const result = classify(
      {
        kind: "upstream_error",
        status: 503,
        body_raw: "",
      },
      makeLog(),
      "req-1",
    );
    expect(result).toEqual(expected);
  });

  it("classifies a 429 as retryable, upstream-retry-exhausted, breaker delta 0 (backpressure, not availability)", () => {
    const expected = {
      error_class: "upstream-retry-exhausted",
      breaker_delta: 0,
    };

    const result = classify(
      {
        kind: "upstream_error",
        status: 429,
        body_raw: "",
      },
      makeLog(),
      "req-1",
    );
    expect(result).toEqual(expected);
  });

  it("classifies a 429 carrying insufficient_quota as upstream-quota-exhausted, breaker delta 0 (body-derived, never breaker)", () => {
    const expected = {
      error_class: "upstream-quota-exhausted",
      breaker_delta: 0,
    };

    const result = classify(
      {
        kind: "upstream_error",
        status: 429,
        body_raw: JSON.stringify({ error: { code: "insufficient_quota" } }),
      },
      makeLog(),
      "req-1",
    );
    expect(result).toEqual(expected);
  });

  it("keeps a 429 with the legitimate rate-limit code on upstream-retry-exhausted — quota discrimination does not widen", () => {
    const expected = {
      error_class: "upstream-retry-exhausted",
      breaker_delta: 0,
    };

    const result = classify(
      {
        kind: "upstream_error",
        status: 429,
        body_raw: JSON.stringify({ error: { code: "rate_limit_exceeded" } }),
      },
      makeLog(),
      "req-1",
    );
    expect(result).toEqual(expected);
  });

  it("classifies a wall-clock abort as gateway-fault, non-retryable, breaker delta 0 (the expiry proves occupancy was exceeded, never proof of an upstream failure)", () => {
    const log = makeLog();
    const expected = {
      error_class: "gateway-fault",
      breaker_delta: 0,
    };

    const result = classify(
      {
        kind: "aborted",
        abort_kind: "wall_clock_expired",
      },
      log,
      "req-1",
    );
    expect(result).toEqual(expected);
    expect(log.error).not.toHaveBeenCalled();
  });

  it("classifies the streaming deadline's abort as gateway-fault, breaker delta 0 (the expiry proves the request outlived its deadline, never that the upstream failed)", () => {
    const log = makeLog();
    const expected = {
      error_class: "gateway-fault",
      breaker_delta: 0,
    };

    const result = classify(
      {
        kind: "aborted",
        abort_kind: "total_timeout",
      },
      log,
      "req-1",
    );
    expect(result).toEqual(expected);
    expect(log.error).not.toHaveBeenCalled();
  });

  it("classifies a response-size-cap abort as upstream-fault, non-retryable, breaker delta 0 (local policy limit is not upstream unavailability)", () => {
    const log = makeLog();
    const expected = {
      error_class: "upstream-fault",
      breaker_delta: 0,
    };

    const result = classify(
      {
        kind: "aborted",
        abort_kind: "response_size_cap",
      },
      log,
      "req-1",
    );
    expect(result).toEqual(expected);
    expect(log.error).not.toHaveBeenCalled();
  });

  it("classifies a possibly-post-send network failure as gateway-fault, non-retryable, breaker delta 1 (no proof the upstream never executed)", () => {
    const expected = {
      error_class: "gateway-fault",
      breaker_delta: 1,
    };

    const result = classify(
      {
        kind: "network_failed",
        pre_send_proven: false,
      },
      makeLog(),
      "req-1",
    );
    expect(result).toEqual(expected);
  });

  it("classifies a connection failure (DNS/ECONNREFUSED) as retryable, upstream-retry-exhausted, breaker delta 1", () => {
    const log = makeLog();
    const expected = {
      error_class: "upstream-retry-exhausted",
      breaker_delta: 1,
    };

    const result = classify(
      {
        kind: "network_failed",
        pre_send_proven: true,
        cause_code: "ECONNREFUSED",
        cause_name: "Error",
      },
      log,
      "req-1",
    );
    expect(result).toEqual(expected);
    expect(log.error).toHaveBeenCalledWith({
      req_id: "req-1",
      cause_code: "ECONNREFUSED",
      cause_name: "Error",
    });
  });

  it("logs null cause fields for a recognized network_failed that carries no cause (the ?? null fallback)", () => {
    const log = makeLog();
    classify({ kind: "network_failed", pre_send_proven: true }, log, "req-1");
    expect(log.error).toHaveBeenCalledWith({
      req_id: "req-1",
      cause_code: null,
      cause_name: null,
    });
  });

  it("logs the raw upstream cause at error level before returning the label, with null cause fields for a status error", () => {
    const log = { error: vi.fn() };
    classify(
      {
        kind: "upstream_error",
        status: 503,
        body_raw: "X",
      },
      log,
      "req-1",
    );
    expect(log.error).toHaveBeenCalledWith({
      req_id: "req-1",
      cause_code: null,
      cause_name: null,
    });
  });
});
