import { describe, it, expect } from "vitest";
import {
  DB_POOL_MAX,
  DEFAULT_DB_STATEMENT_TIMEOUT_MS,
} from "../../src/db/client.js";
import {
  ADMISSION_CAPACITY_POST_AUTH,
  ADMISSION_CAPACITY_PRE_AUTH,
  TENANT_CONCURRENCY_LIMIT,
} from "../../src/config.js";
import { BODY_LIMIT_BYTES } from "../../src/routes/proxy.js";

// Re-computes the K_pre derivation from its inputs and asserts the shipped
// constant equals it: whoever changes an input (pool size, statement
// timeout, the residence tie) is forced to re-derive the capacity instead
// of silently running with a stale ceiling. Bounds: the socket buffers that
// fit in the memory the post-auth slots leave (computed below from the
// post-auth inputs), and the auth-phase drain chain (throughput x
// residence). The smaller wins.

// Max pre-auth residence. Not a production constant: it is inherited from
// statement_timeout (the auth lookup is the phase's only long operation,
// so the query timeout IS the residence ceiling) and kept there by the
// zero-backlog decision. If a future change unties residence from the
// query timeout (e.g. accepting backlog), the ratio below starts moving
// the derived capacity.
const T_PRE_MAX_MS = 2000;

// Largest receive buffer the kernel gives one TCP socket on the deploy
// target: the third value of net.ipv4.tcp_rmem, read on the machine. Three
// readings: 1,448,160 bytes on 2026-08-25, 1,515,008 on 2026-12-07 and
// 1,514,784 on 2026-12-08. The last two come from different boots and
// differ, so the constant takes the highest reading, rounded up. A connection
// parked before authentication can make the kernel hold this much.
const TCP_RMEM_MAX_MIB = 1.445;

describe("pre-auth capacity derivation pin", () => {
  it("K_pre equals the derivation recomputed from its inputs", () => {
    // Sockets that fit in the memory left after the fixed part and the
    // post-auth slots.
    const memoryBound = Math.floor(
      (MEM_AVAILABLE_MIB -
        FIXED_MEMORY_COST_MIB -
        ADMISSION_CAPACITY_POST_AUTH * PER_REQUEST_MIB) /
        TCP_RMEM_MAX_MIB,
    );
    // occupancy = throughput x residence: (pool / statement_timeout) x T_pre_max
    const drainChainBound = Math.floor(
      DB_POOL_MAX * (T_PRE_MAX_MS / DEFAULT_DB_STATEMENT_TIMEOUT_MS),
    );
    const K_pre_derivedCapacity = Math.min(memoryBound, drainChainBound);
    expect(
      ADMISSION_CAPACITY_PRE_AUTH,
      "the pre-auth capacity is not min(socket buffers that fit in the spare memory, auth-phase drain chain): re-derive it from the inputs of this pin. A negative derived value means the fixed part and the post-auth slots do not fit in the available memory: lower the post-auth capacity first",
    ).toEqual(K_pre_derivedCapacity);
  });
});

// Inputs of the post-auth derivation.
// MemAvailable on the deploy target, the lowest of four readings (three on
// 2026-11-18, one on 2026-11-29).
const MEM_AVAILABLE_MIB = 120.2;
const SAFETY_FACTOR = 0.85;
// Peak memory added by each in-flight request whose body has
// MEASURED_BODY_BYTES, with the outbound call under redirect: "manual". The
// highest of three measured means (9.168, 9.257 and 9.342), 2026-11-26 and
// 2026-11-29.
const PER_REQUEST_MIB = 9.342;
// The body size that cost was measured with. Another limit has another cost,
// and only a new measurement gives it.
const MEASURED_BODY_BYTES = 1_572_864;
// Memory the process gains once bodies of that size are in flight, whatever
// their number: the line fitted through the peaks starts this far above the
// steady rest. Measured 2026-11-29 in a container, and a reading on the
// deploy target the same day confirmed that the step exists there.
const FIXED_MEMORY_COST_MIB = 22.1;

describe("post-auth capacity derivation pin", () => {
  it("the body limit is the size the per-request cost was measured with", () => {
    expect(
      BODY_LIMIT_BYTES,
      "the body limit moved without a new measurement of the per-request memory cost: measure the cost for the new size, then re-derive the post-auth capacity",
    ).toBe(MEASURED_BODY_BYTES);
  });

  it("K_post equals the derivation recomputed from its inputs", () => {
    const K_post_derivedCapacity = Math.floor(
      ((MEM_AVAILABLE_MIB * SAFETY_FACTOR) - FIXED_MEMORY_COST_MIB) /
        PER_REQUEST_MIB,
    );
    expect(
      ADMISSION_CAPACITY_POST_AUTH,
      "the post-auth capacity is not floor((MemAvailable x safety factor - fixed part) / per-request cost): re-derive it from the inputs of this pin",
    ).toBe(K_post_derivedCapacity);
  });
});

// Inputs of the per-tenant limit.
// Highest number of simultaneous requests of one tenant in normal use, read
// in the production logs on 2026-11-30, 2026-12-17 and 2026-12-29. Load tests
// run by the operator are left out.
const MEASURED_TENANT_PEAK = 2;
// Room for one request more than that peak.
const TENANT_SLACK = 1;

describe("per-tenant limit derivation pin", () => {
  it("the limit equals the measured peak plus the slack", () => {
    expect(
      TENANT_CONCURRENCY_LIMIT,
      "the per-tenant limit is not the measured peak of one tenant + the slack: re-derive it from the inputs of this pin",
    ).toBe(MEASURED_TENANT_PEAK + TENANT_SLACK);
  });
});
