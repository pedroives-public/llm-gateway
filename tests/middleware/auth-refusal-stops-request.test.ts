import { describe, expect, it } from "vitest";
import { buildApp } from "../../src/app.js";
import type { DrizzleClient } from "../../src/db/client.js";
import {
  createAdmissionGate,
  type AdmissionGate,
} from "../../src/reliability/admission-gate.js";
import { bearer } from "../helpers/fake-auth-db.js";

// A request that authentication refuses must stop there. It must not reach the
// post-auth admission gate, the next step of the request, even when the client
// gets an error answer and the provider is never called. Past that gate a
// request holds one of the post-auth slots and has its body read into memory,
// and both are sized for authenticated tenants only.
//
// The refusal does not stop the request by itself. Authentication sends the
// answer and returns, and Fastify runs the next hook unless that answer has
// already ended. The answer ends at once only while nothing delays the sending:
// an asynchronous onSend hook, such as a compression plugin, makes every row
// below reach the gate. A red here after adding such a hook means the
// authentication hook has to return the reply, so that Fastify waits for it.
//
// The gate under observation is the real one, with a counter in front.

type Row = {
  tenantId: string;
  planTier: string;
  apiKeyStatus: string;
  tenantStatus: string;
};

type Scene = {
  name: string;
  // `null` sends no Authorization header.
  authorization: string | null;
  // What the key lookup answers.
  lookup: () => Promise<Row[]>;
  status: number;
  gateCalls: number;
  because: string;
};

const ACTIVE_ROW: Row = {
  tenantId: "0195f1d2-0000-7000-8000-000000000001",
  planTier: "pro",
  apiKeyStatus: "active",
  tenantStatus: "active",
};

const rows =
  (...found: Row[]) =>
  (): Promise<Row[]> =>
    Promise.resolve(found);

const SCENES: Scene[] = [
  {
    name: "a valid key of an active tenant (control)",
    authorization: bearer(),
    lookup: rows(ACTIVE_ROW),
    status: 200,
    gateCalls: 1,
    because: "an accepted request goes through the gate, so the counter works",
  },
  {
    name: "no Authorization header",
    authorization: null,
    lookup: rows(ACTIVE_ROW),
    status: 401,
    gateCalls: 0,
    because: "a request without a key has no identity",
  },
  {
    name: "a key one character short",
    authorization: bearer().slice(0, -1),
    lookup: rows(ACTIVE_ROW),
    status: 401,
    gateCalls: 0,
    because: "a key of the wrong length was never issued",
  },
  {
    name: "a key that is not in the database",
    authorization: bearer(),
    lookup: rows(),
    status: 401,
    gateCalls: 0,
    because: "a key nobody issued has no tenant",
  },
  {
    name: "a revoked key",
    authorization: bearer(),
    lookup: rows({ ...ACTIVE_ROW, apiKeyStatus: "revoked" }),
    status: 401,
    gateCalls: 0,
    because: "a revoked key is no longer valid",
  },
  {
    name: "a key of a suspended tenant",
    authorization: bearer(),
    lookup: rows({ ...ACTIVE_ROW, tenantStatus: "suspended" }),
    status: 401,
    gateCalls: 0,
    because: "a suspended tenant may not use the gateway",
  },
  {
    name: "a failed key lookup",
    authorization: bearer(),
    lookup: () => Promise.reject(new Error("lookup failed")),
    status: 503,
    gateCalls: 0,
    because: "an identity nobody could confirm is refused, never let through",
  },
  {
    name: "a valid key whose tenant has an unknown plan",
    authorization: bearer(),
    lookup: rows({ ...ACTIVE_ROW, planTier: "platinum" }),
    status: 500,
    gateCalls: 0,
    because: "an unknown plan leaves the tenant's permissions undetermined",
  },
];

function lookupDb(lookup: () => Promise<Row[]>): DrizzleClient {
  return {
    select: () => ({
      from: () => ({
        innerJoin: () => ({
          where: () => ({ limit: lookup }),
        }),
      }),
    }),
  } as unknown as DrizzleClient;
}

describe("a request that authentication refuses stops before the post-auth gate", () => {
  it.each(SCENES)(
    "$name: $status, gate called $gateCalls time(s)",
    async ({ authorization, lookup, status, gateCalls, because }) => {
      const gate = createAdmissionGate(8);
      let calls = 0;
      const countingGate: AdmissionGate = {
        tryAcquire() {
          calls += 1;
          return gate.tryAcquire();
        },
      };

      const app = await buildApp({
        logger: false,
        db: lookupDb(lookup),
        admissionGatePost: countingGate,
        registerProtected: async (scope) => {
          scope.post("/probe", async () => ({ ok: true }));
        },
      });

      try {
        const response = await app.inject({
          method: "POST",
          url: "/probe",
          headers: authorization === null ? {} : { authorization },
          payload: { probe: true },
        });

        expect(
          calls,
          `calls to the post-auth gate, expected ${gateCalls}: ${because}`,
        ).toBe(gateCalls);
        expect(response.statusCode).toBe(status);
      } finally {
        await app.close();
      }
    },
  );
});
