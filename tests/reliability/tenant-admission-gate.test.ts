import { describe, expect, it } from "vitest";
import type { ReleaseSlot } from "../../src/reliability/admission-gate.js";
import {
  createTenantAdmissionGate,
  type TenantAdmissionGate,
} from "../../src/reliability/tenant-admission-gate.js";

const X = "tenant-x";
const Y = "tenant-y";

function admit(gate: TenantAdmissionGate, tenantId: string): ReleaseSlot {
  const release = gate.tryAcquire(tenantId);
  if (release === null) {
    throw new Error(`${tenantId} was refused below its limit`);
  }
  return release;
}

describe("createTenantAdmissionGate — requests in flight per tenant", () => {
  it("admits three requests of one tenant and refuses the fourth", () => {
    const gate = createTenantAdmissionGate(3);

    admit(gate, X);
    admit(gate, X);
    admit(gate, X);

    expect(
      gate.tryAcquire(X),
      "a fourth request must not enter while three are in flight",
    ).toBeNull();
  });

  it("after one release, admits one request and refuses the next", () => {
    const gate = createTenantAdmissionGate(3);
    admit(gate, X);
    admit(gate, X);
    const release = admit(gate, X);

    release();

    admit(gate, X);
    expect(
      gate.tryAcquire(X),
      "one release must make room for one request only",
    ).toBeNull();
  });

  it("a second release of the same request does not lower the count again", () => {
    const gate = createTenantAdmissionGate(3);
    admit(gate, X);
    admit(gate, X);
    const release = admit(gate, X);

    release();
    release();

    admit(gate, X);
    expect(
      gate.tryAcquire(X),
      "releasing one request twice must make room for one request only",
    ).toBeNull();
  });

  it("one tenant's requests never count against another", () => {
    const gate = createTenantAdmissionGate(3);
    admit(gate, X);
    admit(gate, X);
    admit(gate, X);

    admit(gate, Y);
    admit(gate, Y);
    const releaseY = admit(gate, Y);
    expect(gate.tryAcquire(Y), "Y has its own limit of three").toBeNull();

    releaseY();
    expect(
      gate.tryAcquire(X),
      "a release of Y must not make room for X",
    ).toBeNull();
  });

  it("reports how many requests a tenant has in flight, without the refused ones", () => {
    const gate = createTenantAdmissionGate(3);
    expect(gate.getInFlight(X), "a tenant never seen has none").toBe(0);

    const releases = [admit(gate, X), admit(gate, X)];
    expect(gate.getInFlight(X)).toBe(2);
    expect(gate.getInFlight(Y), "X's requests are not Y's").toBe(0);

    releases.push(admit(gate, X));
    gate.tryAcquire(X);
    expect(gate.getInFlight(X), "a refused request is not in flight").toBe(3);

    for (const release of releases) release();
    expect(gate.getInFlight(X), "all three have ended").toBe(0);
  });

  it.each([[0], [-1], [2.5], [Number.NaN]])(
    "refuses to be built with a limit of %s",
    (limit) => {
      expect(
        () => createTenantAdmissionGate(limit),
        "a limit that is not a positive integer must stop the boot",
      ).toThrow(RangeError);
    },
  );
});
