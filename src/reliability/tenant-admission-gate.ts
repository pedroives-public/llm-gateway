import type { ReleaseSlot } from "./admission-gate.js";

export interface TenantAdmissionGate {
  tryAcquire(tenantId: string): ReleaseSlot | null;
  getInFlight(tenantId: string): number;
}

export function createTenantAdmissionGate(limit: number): TenantAdmissionGate {
  if (!Number.isInteger(limit) || limit <= 0) {
    throw new RangeError(
      `tenant admission gate limit must be a positive integer, got ${limit}`,
    );
  }

  const inFlightByTenant = new Map<string, number>();

  function tryAcquire(tenantId: string): ReleaseSlot | null {
    // Keep the check and the increment free of any await: two requests that
    // read the same count would both enter.
    const current = getInFlight(tenantId);

    if (current >= limit) {
      return null;
    }

    inFlightByTenant.set(tenantId, current + 1);
    let released = false;

    return function releaseSlot() {
      if (released) {
        return;
      }

      released = true;

      const current = getInFlight(tenantId);
      if (current <= 1) {
        inFlightByTenant.delete(tenantId);
        return;
      }

      inFlightByTenant.set(tenantId, current - 1);
    };
  }

  function getInFlight(tenantId: string): number {
    return inFlightByTenant.get(tenantId) ?? 0;
  }

  return {
    tryAcquire,
    getInFlight,
  };
}
