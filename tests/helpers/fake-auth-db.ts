import { randomBytes } from "node:crypto";
import type { DrizzleClient } from "../../src/db/client.js";
import type { PlanTier } from "../../src/db/schema.js";

// One valid active row for any presented key, so an authenticated request
// reaches the route under test. Auth edge cases (bad hash, unknown key,
// revoked rows) live in tests/middleware/auth.test.ts, which builds its own
// fakes against a real Postgres row set. The tenant's plan is `pro` unless a
// test names another one.
export function fakeAuthDb(
  tenantId: string,
  planTier: PlanTier = "pro",
): DrizzleClient {
  return authDbAnswering(() => tenantId, planTier);
}

// One tenant per lookup, in call order, whatever key is presented. For tests
// that hold more requests at once than a single tenant is meant to hold.
export function fakeAuthDbInOrder(tenantIds: readonly string[]): DrizzleClient {
  let lookups = 0;
  return authDbAnswering(() => {
    const tenantId = tenantIds[lookups];
    lookups += 1;
    if (tenantId === undefined) {
      throw new Error(`fakeAuthDbInOrder: unexpected auth lookup #${lookups}`);
    }
    return tenantId;
  }, "pro");
}

function authDbAnswering(
  nextTenantId: () => string,
  planTier: PlanTier,
): DrizzleClient {
  return {
    select() {
      return {
        from() {
          return {
            innerJoin() {
              return {
                where() {
                  return {
                    limit() {
                      return Promise.resolve([
                        {
                          tenantId: nextTenantId(),
                          planTier,
                          apiKeyStatus: "active",
                          tenantStatus: "active",
                        },
                      ]);
                    },
                  };
                },
              };
            },
          };
        },
      };
    },
  } as unknown as DrizzleClient;
}

// Authorization header carrying a well-formed throwaway key. Tests that need
// the raw key (to control its HMAC digest) build their own instead.
export const bearer = (): string =>
  `Bearer lkey_${randomBytes(32).toString("base64url")}`;
