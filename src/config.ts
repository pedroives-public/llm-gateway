const KNOWN_DEFAULT_PEPPERS = new Set(["change-me-min-32-chars-recommended"]);

// Inbound time budget. Request cap: 20s = the 1.5 MiB body limit at 1.26 Mbps
// of upload (10s) with 2x margin, so a body still arrives in time at 629 kbps.
// Headers (~1 KiB): 10s. Node enforces both via a sweep every 5s. A stalled
// upload was answered 408 between 22 and 28s after it started (measured
// 2026-11-18), under the 30s handler wall-clock. requestTimeout is a top-level
// Fastify option, the rest createServer-only.
export const REQUEST_TIMEOUT_MS = 20_000;
export const HTTP_SERVER_OPTIONS = {
  headersTimeout: 10_000,
  connectionsCheckingInterval: 5_000,
} as const;

// Post-auth admission capacity: floor((120.2 MiB MemAvailable on the deploy
// target x 0.85 safety factor - 22.1 MiB fixed part) / 9.342 MiB per
// in-flight request) = 8. 120.2 is the lowest of four readings (2026-11-18
// and 2026-11-29), and opening the database pool with ten lookups moved it by
// less than 1 MiB. The fixed part is what the process gains once large bodies
// are in flight, whatever their number (measured 2026-11-29). The 9.342 MiB
// is the peak each request adds with a 1.5 MiB body of conversation text and
// a 1 MiB response, every response landing at once, under redirect: "manual",
// which keeps one copy of the request body until the response ends (measured
// 2026-11-26 and 2026-11-29). Other body shapes cost more.
// The Fly edge hard_limit (10) is the blind backstop sitting above this gate.
export const ADMISSION_CAPACITY_POST_AUTH = 8;

// Requests one tenant may have in flight after authentication, whatever
// number of keys it has: 2 (the highest peak measured for a tenant in normal
// use) + 1 of slack = 3. A coding client whose session starts three agents in
// parallel reaches 3 (measured 2026-12-28).
// Inputs pinned by tests/reliability/admission-derivation-pin.test.ts.
export const TENANT_CONCURRENCY_LIMIT = 3;

// Pre-auth admission capacity: min of socket-buffer headroom (floor(23.4 MiB
// left of the 120.2 after the fixed part and the 8 post-auth slots / 1.445
// MiB tcp_rmem max) = 16) and the auth-phase drain chain (10 DB connections
// / 2 s statement_timeout x 2 s residence = 10, binds).
// Inputs pinned by tests/reliability/admission-derivation-pin.test.ts.
export const ADMISSION_CAPACITY_PRE_AUTH = 10;

// Streaming total-duration deadline: 280 s, chosen inside a derived corridor.
// Floor: 1.5 x 165 s = 247.5 s, where 165 s is the slowest legitimate
// completion measured (gpt-5, reasoning effort medium, 2026-08-26: headers at
// 133 s after a silent reasoning phase, then 32 s of generation). Ceiling:
// under 300 s, the default outbound dispatcher's headersTimeout and
// bodyTimeout, so the gateway's own deadline fires first. Output that fits
// after the silent phase: (280 - 133) s x ~62 tokens/s (same day) = ~9k
// tokens. Cost: 8 post-auth slots held up to 280 s admit ~1.7 requests/min.
// Corridor pinned by tests/reliability/total-duration-derivation-pin.test.ts.
export const STREAM_TOTAL_DURATION_MS = 280_000;

// Bounds the breaker's whole recovery probe, up to `[DONE]`. Measured from the
// production machine (new connection, gpt-4o-mini, max_tokens 1, N=20 each):
// 2026-10-31, off-peak, maximum 2157 ms; 2026-11-04, US business hours, median
// 917 ms and maximum 4576 ms, the wait falling before the response head. 10 s
// keeps more than twice the worst of the 40 attempts. The error is asymmetric:
// too short costs 60 s more of OPEN with a healthy upstream; too long costs
// tenants nothing, since HALF_OPEN fast-fails them like OPEN, only a few
// seconds more before the next attempt when the upstream is dead.
export const PROBE_CLOCK_MS = 10_000;

// The breaker's own bound on a recovery probe attempt that has not voted.
// Twice PROBE_CLOCK_MS: the probe's clock must fire first (its cleanup was
// measured at about 30 ms on 2026-11-06), so this fires only when the probe
// code itself hangs, a gateway defect. A long bound costs tenants nothing,
// since HALF_OPEN fast-fails them like OPEN; it only delays the next attempt
// in that defect case.
export const PROBE_BACKSTOP_MS = 2 * PROBE_CLOCK_MS;

export function getOpenAIApiKey(): string {
  const key = process.env["OPENAI_API_KEY"];
  if (!key) {
    throw new Error("OPENAI_API_KEY environment variable is required");
  }
  return key;
}

export function getOpenAIBaseUrl(): string {
  const override = process.env["OPENAI_BASE_URL"];
  if (!override) {
    return "https://api.openai.com/v1";
  }
  if (!override.startsWith("https://") && process.env["NODE_ENV"] !== "test") {
    throw new Error(
      `OPENAI_BASE_URL must use https:// outside NODE_ENV=test, got: ${override}`,
    );
  }
  return override;
}

export function getProbeModel(): string {
  const value = process.env["BREAKER_PROBE_MODEL"];
  if (value === undefined || value === "" || value !== value.trim()) {
    // The received value is left out on purpose: a secret pasted into the
    // wrong variable must not reach the boot log.
    throw new Error("BREAKER_PROBE_MODEL must name a model");
  }
  return value;
}

export function getPepper(): string {
  const pepper = process.env["GATEWAY_HMAC_PEPPER"];
  if (!pepper) {
    throw new Error("GATEWAY_HMAC_PEPPER environment variable is required");
  }
  if (pepper.length < 32) {
    throw new Error("GATEWAY_HMAC_PEPPER must be at least 32 characters");
  }
  if (KNOWN_DEFAULT_PEPPERS.has(pepper)) {
    throw new Error(
      "GATEWAY_HMAC_PEPPER must be changed from the default value. Generate one with: openssl rand -base64 32",
    );
  }

  return pepper;
}

export function getStreamingEnabled(): boolean {
  const value = process.env["STREAMING_ENABLED"];
  if (value === undefined) {
    return false;
  } else if (value === "true") {
    return true;
  } else if (value === "false") {
    return false;
  } else {
    // The received value is left out on purpose: a secret pasted into the
    // wrong variable must not reach the boot log.
    throw new Error('STREAMING_ENABLED must be either "true" or "false"');
  }
}
