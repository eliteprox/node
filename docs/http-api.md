# HTTP API

Routes are unversioned. Orchestrator routes support a deployment base path;
signer, discovery, and redeemer routes are served at the listener root. A proxy
exposing these services under a base path must strip it before forwarding requests.
See [orchestrator setup](orchestrator.md), [signer setup](signer.md),
[discovery setup](discovery.md), and [redeemer setup](redeemer.md) for configuration.

## Live Runner HTTP

| Method and route | Purpose | Auth / envelope |
| --- | --- | --- |
| `POST /runners/heartbeat` | Register or reconcile dynamic runner | `Authorization` bootstrap credential on first call, runner-scoped heartbeat credential thereafter; JSON `runner_id`, `version`, `seq`, and `apps` snapshot; response includes interval, TTL, optional new credential, app reconciliation and `o2r`. |
| `POST /runners/{runner_id}/unregister` | Remove dynamic runner | Scoped heartbeat credential. |
| `GET /discovery` | Find available runners | JSON discovery entries with app, URL, mode, capacity and price. |
| `POST /apps/{app_id}/session` | Reserve persistent session | JSON `session_id`, `app_url`, `control_url`; on-chain mode first returns a [payment challenge](#payment-handshake-and-signer-identity). |
| `POST /apps/{app_id}/session/{session_id}/stop` | Stop client session | Session authorization and callback reconciliation. |
| `POST /apps/{app_id}/session/{session_id}/payment` | Submit a ticket payment | On-chain only. |
| `POST /refresh-payment` | Refresh ticket parameters for the same payer and manifest | On-chain only; JSON request with a payer address and `manifest_id`. |
| `* /apps/{app_id}/session/{session_id}/app/{app_path...}` | Persistent proxy | Preserve HTTP method, streaming, SSE and WebSocket semantics and Livepeer session headers. |
| `* /apps/{app_id}/app/{app_path...}` | Single-shot proxy | Transient capacity-limited reservation; identical session/control headers and cancellation ownership. |
| `POST /runner/{app_id}/session/{session_id}/channels` | Create generic trickle channels | Scoped session callback token; JSON `channels`. |
| `DELETE /runner/{app_id}/session/{session_id}/channels` | Delete generic trickle channels | Scoped session callback token. |
| `POST /runner/{app_id}/session/{session_id}/proxy` | Create session proxy URL | Scoped session callback token; JSON `target_url`; destination policy applies. |
| `POST /runner/{app_id}/session/{session_id}/stop` | Runner callback to release session | Scoped session callback token. |
| `* /ai/trickle/{channel...}` | Generic channel traffic | Use the returned channel URL; see the [Trickle protocol](../trickle/README.md). |

SDK revisions and fixture setup are documented in
[development](development.md#sdk-integration-fixtures).

A heartbeat can use top-level app fields for one app or supply a full `apps`
snapshot. Mixing the two formats returns HTTP 400. Each snapshot entry has
`id`, `app`, `version`, and `runner_url`, plus `mode`, `proxy`, `capacity`,
`price_info`, `status`, `metadata`, `gpu`, and `session_ids` as needed. Top-level
`version` is the runner SDK version; `apps[].version` is the application version.
Capacity defaults to one; price units and currencies are trimmed and lowercased.

Set `gpu.name` to the model name NVML reports, unchanged, for example
`NVIDIA H100 80GB HBM3`. `nvidia-smi --query-gpu=name --format=csv,noheader`
prints the same name.
Clients filter discovery by short names such as `H100`, which match it.

Set `apps[].openapi_url` to a client-reachable absolute HTTP(S) URL for the app's
OpenAPI JSON document. Single-app heartbeats use top-level `openapi_url`.
To clear the link in a later heartbeat, omit the field or send `null` or an empty string.
For static runners, set `OpenAPIURL` in the runner configuration.

Runners send a strictly increasing uint64 `seq` after registration with
each heartbeat. Successful responses echo the `seq`. Rejected `seq` values do
not update runner state on the orchestrator. A fresh registration or loss of
orchestrator state starts a new sequence. A reconnecting runner can resume from
the `seq` returned in a 409 response.

App IDs are unique per node; names may repeat. Omit `id` to generate one, then
retain the returned ID in later snapshots. O2R events use `app_id`.
Successful full `apps` snapshot responses list all runner registrations,
including draining apps, and Node's session IDs, including pending payment
reservations. Absence from a fresh, complete response confirms removal;
`"apps":[]` means no registrations remain.
See [public URLs](orchestrator.md#public-urls-and-tls) for `RunnerServiceURL`, and
[sessions and proxies](orchestrator.md#sessions-and-proxies) for pricing, release
behavior, and proxy routes.

Dynamic runners are marked as ready in the heartbeat after registration.

## Discovery HTTP

The response body follows the [discovery JSON Schema](discovery.schema.json).

`GET /discovery` lists local runners on an orchestrator. Standalone discovery
lists cached runners grouped by orchestrator. Each group includes the
orchestrator's public HTTP(S) base URL in `address` and its Ethereum address in
`orchestrator`. Standalone discovery may prepend an entry containing only
`nodes` metadata.

```json
[
  {"nodes": [
    {"url": "https://orch.example.com:8935", "queried_at": "2026-10-22T18:05:00Z"}
  ]},
  {"address": "https://orch.example.com:8935",
   "orchestrator": "0x1111111111111111111111111111111111111111",
   "runners": [
     {"url": "https://orch.example.com:8935/apps/a1/app", "app": "example", "observed_at": "2026-10-22T18:05:00Z",
      "openapi_url": "https://docs.example.com/example/openapi.json"}
   ]}
]
```

Runner records represent ready apps and carry mode, capacity, prices, and optional
metadata, GPU, and `openapi_url` fields. Clients can fetch the OpenAPI document
directly using the advertised URL before opening a session.
Known fields must use the documented casing and types. Discovery skips malformed
records, including duplicate keys and invalid Unicode.
Discovery preserves runner records and omits null or empty `openapi_url` values.

`nodes` lists successfully queried, non-evicted sources, and `queried_at` records
each source's last successful query time. The advertised `url` omits the source
query and a final `/discovery` path segment, including percent-encoded spellings.
Other paths and trailing slashes are retained. Empty node and runner lists are
omitted. With neither to advertise, discovery returns `[]`. See
[discovery setup](discovery.md) for caching, advertising switches, limits, and
metrics.

`observed_at` is an RFC3339 timestamp, allowing fractional seconds. Orchestrators
stamp local runners at response time; discovery preserves that timestamp.
Collectors and signers skip missing/invalid timestamps and those over 30 seconds
in the future. Empty inventories succeed; sources advertising runners with no
valid records fail. Duplicate runner URLs use the newest record and its owning
address; ties keep the first in source, entry, then runner order.
For each base URL, the entry with the newest retained runner observation
determines `orchestrator`. If that entry omits the field, the merged entry omits
it too. Equal timestamps keep source and entry order.

### GPU filters

Standalone discovery's `GET /discovery` and the signer's
`GET /discover-orchestrators` accept `gpu` filters. A `gpu` value matches a GPU
name that equals it in any case, or that contains the value's words in order
and next to each other. Words are runs of letters and digits, compared
case-insensitively. `H100` and `h100 80gb` match `NVIDIA H100 80GB HBM3`; `H10`,
`80`, `H100 PCIe` and `80GB H100` do not. A value also matches variants, so
`RTX 3060` matches `NVIDIA GeForce RTX 3060 Ti`. Check the returned `gpu.name`
or `gpu.vram_mb` to narrow further. Names and values longer than 256 bytes or
with more than 16 words match only exactly. Spaces around names and values are
ignored. An empty `gpu` value matches runners without a GPU name, and a
malformed one, such as `gpu=%ZZ`, matches nothing. Repeat `gpu` to match any of
several values.

Standalone discovery has no other filters. It filters runners after
deduplicating them, keeps the `nodes` entry, and omits entries left without
runners. `--dump` output is never filtered.

## Remote signer HTTP

| Method and route | Response / request |
| --- | --- |
| `POST /sign-orchestrator-info` | JSON `address`, `signature`, and optional `metadata`. |
| `POST /generate-live-payment` | JSON request with Protobuf `orchestrator` bytes and signed client state; supports `live` and `fixed`. |
| `GET /discover-orchestrators` | Discovery JSON, including runner information. |

### Discovery filters and results

`GET /discover-orchestrators` returns cached runner inventories.

After [deduplicating runners](#discovery-http), the signer matches `app`
case-insensitively, `gpu` as described in [GPU filters](#gpu-filters), and
`orchestrator` against the advertised Ethereum address case-insensitively,
including the `0x` prefix. A match can use any of a filter's repeated values and
must satisfy all supplied filters. An `orchestrator` filter excludes entries
without an address. Empty or invalid values match no address. A filter given
only malformed values, such as `app=%ZZ`, matches nothing.

`caps` and payment price ceilings do not apply.
Results contain `address`, matching `runners`, and `last_seen`, the successful
poll time of the cached source in UTC. A usable cache with no matches yields HTTP
200 and `[]`. The signer returns 503 when no usable cache is available. Cached
results can remain available while a source is unreachable.

Runner details are abbreviated in this example.

```json
[
  {
    "address": "https://orch.example.com:8935",
    "orchestrator": "0x1111111111111111111111111111111111111111",
    "runners": [
      {"url": "https://orch.example.com:8935/apps/a1/app", "app": "example", "observed_at": "2026-10-22T18:05:00Z"}
    ],
    "last_seen": "2026-10-22T18:05:01Z"
  }
]
```

Grants restrict outbound connections, not returned URLs. See
[signer discovery configuration](signer.md#configure-discovery).

### Payment handshake and signer identity

1. Call `POST /sign-orchestrator-info` with no request body. It returns the
   signer's Ethereum account `address`, a hex `signature` over that address,
   and optional `metadata`.
2. Open a persistent session with `POST /apps/{app_id}/session` or call the
   single-shot endpoint at `/apps/{app_id}/app/{app_path...}`. Send the signer's
   `address` as `Livepeer-Payer-Address` and, when supplied, its `metadata` as
   `Livepeer-Payer-Metadata`. A single-shot upload can send an empty body for
   this request and send the upload when retrying with the payment header.
   The Livepeer Python Gateway SDK can do this automatically.
3. Node returns HTTP 402 with a payment challenge. Pass its `payment_params` as
   `orchestrator` to `POST /generate-live-payment`. See
   [payment requests and responses](#payment-requests-and-responses).
4. Retry the opening request with the signer's `payment` in `Livepeer-Payment`
   and `segCreds` in `Livepeer-Segment`.

`metadata` uses `application/x-www-form-urlencoded`. For example, `tev=123&bev=456`
advertises per-ticket and per-batch expected-value limits in wei. The signer
rounds limits down to whole wei. Node accepts positive base-10 integers.

If present, send one metadata header with 1–520 encoded bytes and a limit of 64
encoded bytes per pair. Node ignores unknown keys. Duplicate EV keys, invalid
EV values, and malformed metadata return HTTP 400. For each of `tev` and `bev`,
Node uses the lower of its configured cap and any advertised cap.
`/refresh-payment` reuses the session's effective caps when recomputing ticket
terms using current funding.

### Payment requests and responses

`POST /generate-live-payment` accepts a JSON body:

| Field | Format and behavior |
| --- | --- |
| `orchestrator` | Required Base64-encoded `OrchestratorInfo` Protobuf; use the challenge's `payment_params`. |
| `type` | Required `live` or `fixed`. |
| `ManifestID` | Defaults to the challenge's auth session ID; if supplied, it must match. |
| `app` | Optional application name, bound into subsequent signed state. |
| `state` | Omit on the first call; thereafter, pass the returned object unchanged. Its `state` and `sig` fields are Base64 strings. |
| `maxPrice` | Optional positive wei ceiling: `price`, `currency: "wei"`, and `unit: "seconds"` for `live` or `"fixed"` for `fixed`. |

Success returns `payment`, `segCreds`, and `state`. Send the first two as the
orchestrator's `Livepeer-Payment` and `Livepeer-Segment` headers. State is bound
to the ticket recipient, application, payment type, and manifest ID.
Earlier state can be replayed; HTTP retries can generate separate tickets.
Parameter refresh preserves the state sequence and resets the ticket nonce for
new randomness. Compatible signer replicas can continue client-held state;
recipients reject duplicate tickets.

Requests are limited to 1 MiB, with a five-second body deadline, a 30-second
request deadline, and 64 concurrent requests. Oversized payment request bodies
return 400; admission exhaustion returns 503.

### Payment limits and refresh

Configured USD ceilings are `MaxHourlyPrice / 3600` for live work and
`MaxFixedPrice` for fixed work. Request and webhook wei ceilings also apply;
the price cannot exceed the initial session price. Comparisons are exact.

`ETHUSDFeed` supplies the conversion rate unless `WeiPerUSD` overrides it.
Feed observations refresh every hour and expire after `ETHUSDMaxAge`
(default two hours). A missing or stale rate makes payment generation and
readiness return 503; `/sign-orchestrator-info` and discovery remain available.
Fixed rates never refresh or expire.

| Ticket limit | Default and scope |
| --- | --- |
| `MaxTicketEV` | 3,000,000,000,000 wei expected value per ticket. |
| `MaxBatchEV` | 20,000,000,000,000 wei expected value per batch. |
| `DepositMultiplier` | 1; face value cannot exceed deposit divided by this value. Must be at least 1. |
| Batch size | At most 100 tickets; issued credit covers at least the greater of the fee and one ticket's EV. Unused credit remains in signed state. |

Payment generation requires payer deposit and recipient-claimable reserve,
complete creation-round metadata, and a nonzero, 20-byte ticket recipient.
The supplied creation round and hash are retained.
Parameters within one L1 block of expiry, authentication within three minutes
of expiry, or a carried ticket nonce at least 500 require refresh (480).
A new recipient randomness hash resets the nonce; individual
ticket nonces must be from 1 through 599. On Arbitrum, parameter expiry uses the L1
clock. Parameter expiry is supplied by the caller; these checks do not establish
the provenance of an arbitrary challenge.

### Authorization webhook

The [configured webhook](signer.md#authorization) receives a JSON `POST` before
signing. Its body contains client `headers` (arrays of values) and proposed
payment `state`, without the ticket batch. Example with selected state fields:

```json
{
  "headers": {"Signer-Auth-Id": ["auth-456"]},
  "state": {
    "StateID": "session-1",
    "ManifestID": "manifest-1",
    "App": "example",
    "Type": "live",
    "SenderNonce": 7,
    "Balance": "500/1",
    "FeeWei": "100",
    "FeeUSD": "0.01",
    "SequenceNumber": 3
  }
}
```

The webhook must return HTTP 200 with a JSON decision:

| Field | Required | Meaning |
| --- | --- | --- |
| `status` | Yes | 200 approves; a value from 400 through 599 rejects with that signer status. |
| `reason` | No | Optional string; never returned to the client. The signer generates rejection messages. |
| `expiry` | No | Unix seconds until approval may be reused. Omitted, zero, negative, or expired values authorize each call. |
| `auth_id` | No | Authorization identity; takes precedence over the incoming `Signer-Auth-Id`. |
| `maxPrice` | No | Positive wei ceiling in the request's payment unit; retained during cached approval. |

Example approval with an optional price ceiling:

```json
{"status": 200, "auth_id": "auth-456", "maxPrice": {"price": 1300, "currency": "wei", "unit": "seconds"}}
```

For rejection, still return HTTP 200, with the desired error in `status`:

```json
{"status": 403}
```

An unavailable webhook, redirect, non-200 HTTP response, invalid decision,
or malformed webhook price ceiling returns 502. Invalid request price ceilings
return 400; exceeded ceilings return 481.
Changing an established auth ID returns 403. Changing the configured webhook
URL or headers invalidates cached approval. The final auth ID must match
established state; omitting `Signer-Auth-Id` does not authenticate a caller. During
cached approval, signed state is a bearer credential.

Webhook header files accept one comma-separated record of `Header: value`
entries. Names are case-insensitive; repeated names retain multiple values.
Quote an entire entry using CSV syntax when its value contains commas, for
example `"X-List: a,b",Authorization: Bearer credential`.

### Response codes

| Signer status | Client action |
| --- | --- |
| 400 | Correct request fields, ticket exposure, price ceilings, signed state, or payer funds/chain access detected during precheck. |
| 403 | Correct an authorization identity mismatch or review the webhook's rejection policy. |
| 413 | Reduce the accounting event size; no payment credentials were returned. |
| 480 | Refresh payment parameters or orchestrator authentication. |
| 481 | The price exceeds a ceiling or the initial session price. |
| 482 | No tickets are needed; skip this payment cycle. |
| 500 | Payment generation or signing failed. |
| 502 | Restore the authorization webhook or correct its response. |
| 503 | Retry after payment dependencies, discovery sources, or accounting storage recover. |

## Redeemer HTTP

`POST /tickets` submits one winning ticket to a standalone redeemer. Send a JSON
object with `chain_id` (a decimal string), `controller` (an Ethereum address),
and `ticket`. The chain and Controller must match the redeemer's configuration.
The `ticket` object contains:

| Fields | Encoding |
| --- | --- |
| `payer_address`, `recipient` | Ethereum addresses: `0x` plus 40 hex digits |
| `face_value`, `win_prob`, `recipient_rand`, `params_expiration_block` | Unsigned uint256 decimal strings |
| `ticket_nonce` | Unsigned 32-bit JSON integer |
| `creation_round` | Nonnegative int64 decimal string |
| `recipient_rand_hash`, `creation_round_block_hash` | `0x` plus 64 hex digits |
| `sig` | `0x` plus 130 hex digits; low-S Ethereum message signature with recovery byte 27 or 28 |

The redeemer accepts only valid winning tickets. After storing a ticket it
returns `202` with `{"ticket_hash":"0x..."}`. Resubmitting the same ticket returns
the same response, including when the redeemer's queue is full. JSON field
order, address case, and another valid winning signature do not change identity.
This response confirms storage. On-chain redemption happens separately.

Invalid input or a mismatched chain/Controller returns `400`; a different
`params_expiration_block` for an already stored ticket returns `409`. A full
redeemer queue, too many concurrent submissions, or a storage failure returns
`503`. Requests are limited to 16 KiB.

`params_expiration_block` is the L1 expiration block of the orchestrator's payment
parameters. This field is not covered by the payer's signature; submitters must
preserve the value issued by the orchestrator. Protect ticket submissions with
TLS and endpoint authentication in your deployment; see [redeemer setup](redeemer.md).

### Redeemer authorization webhook

When [configured](redeemer.md#authorization-webhook), the redeemer checks each submitted ticket.
It sends the webhook a JSON POST, for example:

```json
{
  "headers": {"Authorization": ["Bearer caller-credential"]},
  "ticket": {"sig": "0x...", "recipient_rand_hash": "0x..."}
}
```

The example shows selected [ticket fields](#redeemer-http). The webhook receives
all those fields except `recipient_rand`.

The webhook must return HTTP 200 with a JSON decision, for example:

```json
{"status": 200}
```

| Decision `status` | Result | Client response |
| --- | --- | --- |
| 200 | Approve the ticket. | 202 Accepted if validation and storage succeed. |
| 409 | Deny the ticket. | 403 Forbidden |
| Other 400–599 | Deny the ticket. | Same status |

A redirect, timeout, non-200 response, or invalid decision returns 502. The
timeout is five seconds.

## Accounting events

Optional Kafka accounting emits `create_signed_ticket` JSON events with
live/fixed fields. Compatibility fields include an empty `gateway`
and zero `pixels`. Events describe the generated payment and final authorization
identity, using the USD rate captured for price validation.

Events are persisted before payment data is returned. Unavailable or full
outbox storage returns 503. Delivery is at least once: retries reuse the same
ID and payload, and consumers must deduplicate IDs. Separate signing requests
emit separate events, including requests whose responses are interrupted after
persistence. See [Kafka accounting](signer.md#kafka-accounting-and-budgets).

The outbox defaults to `events.sqlite` and 256 MiB of pending JSON
payloads; SQLite and WAL overhead are additional. Serialized events exceeding
either the total outbox quota or 1 MiB minus 1 KiB for Kafka framing return 413,
without payment credentials or changing readiness. Failed local persistence
or exhausted capacity returns 503. Kafka outages allow signing while the outbox
has capacity. See [recovery](payment-recovery.md#signer-accounting-recovery)
for backups and replay after restart.

See signer [monitoring](signer.md#readiness-and-monitoring) and
[Kafka configuration](signer.md#kafka-accounting-and-budgets).

## Codec checks

`pm/wire` retains consumed fields with their original Protobuf numbers:
`OrchestratorInfo` 1–4 and 6, `TicketParams` 1–7, `PriceInfo` 1–2,
`AuthToken` 1–3, `TicketExpirationParams` 1–2, `Payment` 1–5, payer params
1–2, and `SegData` 1, 3, 5 and 8. Other fields are skipped.

Python fixtures in `pm/wire/wire_test.go` check binary compatibility. Differential
tests compare the decoder with the generated runtime for merged messages,
unknown/wrong-wire fields, UTF-8, and bounds. Nonces outside uint32 are rejected.
See [development](development.md) for fixtures and test commands.
