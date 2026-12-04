export type Outcome =
  | {
      kind: "upstream_error";
      status: number;
      body_raw: string;
      retry_after?: string;
    }
  | {
      kind: "undecodable";
      undecodable_kind: "non_sse_head" | "head_without_body" | "unparsable_body";
    }
  | {
      kind: "upstream_3xx";
      status: number;
    }
  | {
      kind: "upstream_misdirected";
      status: number;
    }
  | {
      kind: "network_failed";
      pre_send_proven: boolean;
      cause_code?: string;
      cause_name?: string;
    }
  | {
      kind: "ok";
      status: number;
      body_parsed: unknown;
    }
  | {
      kind: "aborted";
      abort_kind: "response_size_cap" | "wall_clock_expired" | "total_timeout";
    };

export type ErrorOutcome = Exclude<Outcome, { kind: "ok" }>;
