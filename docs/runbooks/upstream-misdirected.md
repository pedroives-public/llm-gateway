# UPSTREAM_MISDIRECTED: the upstream answered 421

This ending raises no `operational_alert`. The responder arrives from a `502`
reported by a consumer, or from the `req_complete` line below.

**Log line**

Duration fields omitted:

```json
{"level":30,"event":"req_complete","req_id":"...","status":502,"error_class":"upstream-fault","stream":false,"attempts":1,"retry_disposition":"ineligible","terminal":"UPSTREAM_MISDIRECTED"}
```

A request sent with `stream: true` writes the same line with `"stream":true`.

**One attempt, two requests**

`attempts` counts the gateway's attempts, and one attempt is one `fetch` call.
When the upstream answers `421`, the runtime sends the same request once more
inside that call. A line with `"attempts":1` and this terminal therefore means
two complete requests at the upstream, each with the same body. Count two
requests per line when comparing these lines with the provider's own logs.
This holds when the first response had already ended. When it had not, the
gateway never sees the `421` (next section).

The terminal says that the upstream answered `421` to the second request as
well. When the second request succeeds, the gateway never sees the first
answer. The request then ends as a success with `"attempts":1`, and no line in
the gateway shows the `421`.

**When the gateway never sees the 421**

If the first `421` arrives while its body has not ended, the runtime cancels
the whole fetch. The second request reaches the upstream with no body, fetch
fails, and the gateway never sees a status. The client gets `500` with code
`unhandled_exception`, the breaker records INCONCLUSIVE, and no `req_complete`
is written. Two error lines remain: `Unrecognized upstream rejection` with
`"cause_code":"UND_ERR_REQ_CONTENT_LENGTH_MISMATCH"`, then the handler's
`unhandled exception in proxy handler`. The code names a length mismatch, not
a `421`, and another cause can produce it, so reproduce the request as in step
3 below before concluding. Measured on Node 22.

**Impact**

The client gets `502` with `x-gateway-error-class: upstream-fault` and code
`upstream_misdirected`. The gateway writes the whole answer. Nothing of the
upstream's answer reaches the client, not even `Retry-After`. The gateway adds
no attempt of its own.

Each of these requests counts as one failure for the circuit breaker. Five
failures within 30 seconds open it, and then requests get `503` with code
`circuit_breaker_open`. If the recovery probe meets a `421`, it fails and the
breaker opens again.

**Meaning**

`421` says that the server that was reached cannot or will not answer for the
request's target (RFC 9110, section 15.5.20). It is about the address, not
about the content of the request.

**Diagnosis**

1. Filter the deployment's logs by `UPSTREAM_MISDIRECTED` and by
   `UND_ERR_REQ_CONTENT_LENGTH_MISMATCH`. Each line is one request of a
   consumer. Several lines in a short time point at the endpoint or at the
   route to it.

2. Check the configured endpoint. The gateway sends every request to
   `OPENAI_BASE_URL` followed by `/chat/completions`. If a recent deploy or
   secret change touched that value, start there.

3. Run the curl of Step 1 of
   [`upstream_redirect_blocked`](README.md#upstream_redirect_blocked). Its
   first line is the status of the configured endpoint. A `421` there
   reproduces the answer outside the gateway. A `401` is expected without a
   credential: the `421` does not reproduce from your machine, so run the same
   curl from inside the deployment before concluding anything.

**Fix**

If the endpoint changed, correct `OPENAI_BASE_URL` and redeploy. If the
endpoint is right and the `421` continues, take it to the provider with the
time of the lines. There is no setting in the gateway that turns the second
request off.

**Verify**

Send one real request through the gateway and confirm `200`.
