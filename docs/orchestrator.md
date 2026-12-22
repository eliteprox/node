# Running an orchestrator

The orchestrator registers and advertises runners, reserves sessions, and
forwards HTTP, SSE, WebSocket, and [Trickle](../trickle/README.md) traffic.
It supports persistent sessions and single-shot requests in on-chain or off-chain mode.

Start with the [local example](../README.md#run-a-local-example). For deployment,
copy the [configuration example](../configs/orchestrator/config.example.toml),
set its paths and destinations, and run:

```sh
livepeer orchestrator --config /etc/livepeer/orchestrator.toml
```

## Register runners

Configure a bootstrap credential, a static runner file, or both.

Dynamic runners register through `POST /runners/heartbeat` using the bootstrap
credential. The response supplies a credential scoped to that runner for later
heartbeats and unregister requests. Set `BootstrapSecretFile` as described in
[configuration and secrets](configuration.md#credential-files). If you use only
dynamic runners, omit `RunnerConfig`.

Static runners load from `RunnerConfig`: `[[Runners]]` tables with Go field
names such as `RunnerURL`, `HealthURL`, and `HealthCode`, plus optional
`[Runners.GPU]` and `[Runners.PriceInfo]`. Follow the
[runner example](../configs/orchestrator/runners.example.toml); omit
`BootstrapSecretFile` for static-only operation. Health URLs are checked every
`HeartbeatInterval` (default five seconds). A runner with a health URL is unavailable
until its first successful check; three consecutive failures release its sessions.

`GET /discovery` lists this orchestrator's available runners; aggregate multiple
orchestrators with [discovery](discovery.md). Off-chain operation accepts quoted
prices but advertises free service. Enable payments below to charge clients.

## Allow local and private destinations

Use separate [destination grants](configuration.md#destination-grants) for local
or private connections:

| Setting | Permits private destinations for |
| --- | --- |
| `RunnerGrants` | Application requests to runners |
| `SessionProxyGrants` | Targets supplied when creating a session proxy |
| `HealthGrants` | Static runner health checks |

For a runner and health endpoint at `127.0.0.1:9000`, set both:

```toml
RunnerGrants = ["127.0.0.1"]
HealthGrants = ["127.0.0.1:9000"]
```

To allow a private subnet, use a CIDR such as `"192.168.1.0/24"` in each setting.

Outbound HTTPS uses system certificate trust. Ethereum RPC connections do not
require grants.

## Public URLs and TLS

`ServiceURL` is the public base URL advertised to clients, defaulting to
`http://<Listen>`. Set `RunnerServiceURL` if runners reach the listener through
a different URL such as Docker. That URL is used for heartbeat responses,
session callbacks, Trickle `internal_url`, and the orchestrator-to-runner (O2R)
control channel. Client discovery, session, proxy, and channel URLs continue
to use `ServiceURL`.

The application listener serves HTTP and defaults to loopback. Use explicit
IP:port addresses for `Listen` and `MetricsListen`, including IPv6 addresses
such as `[::1]:8935`. `Listen = "unsafe@0.0.0.0:8935"` or `"unsafe@[::]:8935"` binds all
interfaces. Terminate public HTTPS in a reverse proxy and set `ServiceURL` to
its HTTPS address. See
[probe addresses](configuration.md#local-storage-and-probes).

## Sessions and proxies

Each session keeps its reserved endpoint, app/mode settings, price, and payment status.
Heartbeat and exchange-rate updates affect new sessions. Releasing a session
immediately frees capacity, revokes its token, and removes its channels and proxies.
A runner stop gives in-flight HTTP, SSE, and WebSocket requests up to one second
to finish; all other releases cancel them immediately. This applies to both
persistent and single-shot sessions.

Persistent sessions expire after 30 seconds of inactivity by default. The idle
timer starts at admission and restarts when the last forwarded application
request finishes. Long-running requests such as SSE or WebSockets keep the session
active, as will periodic requests.
Set `SessionIdleTimeout` to 0 to disable, or a positive duration value such as "1m".

A registered app can complete a persistent session by returning one
`Livepeer-Session-Complete` header on a finite `200`, `204`, `4xx`, or `5xx`
response once the result and any advertised artifacts are ready. Node accepts
the signal on the direct session app route, all automatic app proxy URLs, and
callback-created proxies that omit `target_url`. Empty and null values count
as explicit targets. Single-shot sessions, SSE, upgrades, and trailers cannot
signal completion. Node strips the header from all proxied requests and
responses.

Use `now` to release when Node finishes proxying the response, `idle` to wait
for `SessionIdleTimeout`, or a Go duration such as `10s` to set a collection
window, capped at `SessionIdleTimeout`. When `SessionIdleTimeout` is zero, every
valid signal acts as `now`. The first accepted signal sets a fixed window, which
starts when proxying ends, even if the response is aborted. During that window,
`now` can release the reservation when its response finishes, up to the existing
deadline. Clients can retry the result and fetch artifacts through the same app
URL until release.
At the deadline, Node cancels any remaining transfers and releases capacity.
Clients can still use `/stop` to release earlier.

When a runner heartbeat omits an app, the orchestrator removes it from discovery
and stops new sessions while existing sessions drain. The first omission sets the
deadline; repeated omissions do not extend it. A newer snapshot listing the app
cancels the drain. `DrainTimeout` / `--drain-timeout` sets the limit for all apps
on the orchestrator (default and maximum: 12 hours; zero ends sessions immediately).
Set it in TOML or with `LIVEPEER_ORCHESTRATOR_DRAIN_TIMEOUT`. Unregistering a runner
or letting its heartbeat expire ends its sessions. An orchestrator restart ends
all sessions. See the [heartbeat contract](http-api.md#live-runner-http) for removal confirmation.

Enabling an app's proxy creates an automatic proxy belonging to that app; use its
returned proxy ID and URL. Without a URL template, generated URLs use
`ServiceURL/run/{proxy}`. The earlier
`/proxy/{proxy}` path remains an alias for active proxies. A runner can also
create a session proxy through its callback route with a `target_url`.

`ProxyURLTemplate` accepts a hostname label or final path segment, for example
`https://{proxy}.apps.example` or `https://apps.example/proxy/{proxy}`. Configure
DNS, TLS, and forwarding to this listener for those URLs. Hostname routing uses
the actual Host header. Single-shot domain proxies require an app registration ID
that is a lowercase DNS label of at most 63 characters.

Client API requests use the Host from `APIOriginURL`, which defaults to
`ServiceURL`. If a reverse proxy rewrites Host, set `APIOriginURL` to an
HTTP(S) URL with the Host it sends, without a path.

To remove headers from app requests, set `ExcludedHeaders`, for example:
`["CF-Access-*"]`. Matching is case-insensitive. To remove selected cookies while
preserving other cookies, set `ExcludedCookies`, for example
`["CF_Authorization"]`. Cookie names match exactly and are case-sensitive.
Excluding the entire `Cookie` header still removes all cookies.

## Enable payments

The orchestrator defaults to off-chain mode. For Arbitrum One, set
`Network = "arbitrum-one-mainnet"` in the file passed to `--config` or pass
`--network arbitrum-one-mainnet`.

- Set `OrchestratorAddress` / `--orchestrator-address` to the registered public
  address that receives ticket proceeds.
- `RPCURLFile` or `LIVEPEER_ORCHESTRATOR_RPC_URL`: RPC credential.
- `TicketFaceValue`: baseline payout for a winning ticket in wei.

For a custom network, also set `ChainID`, `Controller`, and either `WeiPerUSD`
or `ETHUSDFeed`. Set `RedeemerDB` / `--redeemer-db` to override the
[default database path](configuration.md).

Use a hardware wallet or Safe multisig for your registered orchestrator
account and authorize a [reward caller](reward-caller.md) to claim rewards
each round. Follow [Activate on Arbitrum](https://docs.livepeer.org/network/guides/orchestrator-activate)
for registration.

For local redemption, [create a dedicated wallet](configuration.md#prepare-a-keystore),
fund it with ETH for gas, and set `KeystoreFile` and `KeystorePasswordFile`.
Startup rejects the recipient's keystore and any keystore whose address is
registered or active as an orchestrator. To keep the redemption wallet off the
working machine, use a [remote redeemer](#use-a-remote-redeemer).

The recipient must be active on the configured chain before accepting ticket
payments. Runner prices use USD per hour for live work or USD per fixed request.
Hourly discovery prices are normalized to USD and wei per second.

Node sizes tickets when it issues or refreshes payment parameters. It
starts from `TicketFaceValue` and caps the payout by the payer's deposit divided
by `PayerDepositMultiplier` (default 1) and by the recipient's claimable reserve.
The full claimable reserve is available when this payer has no redemptions already
in flight locally with this recipient or their deposit is at least three times the
total face value of those redemptions. Below that threshold, Node subtracts that
face value from the reserve cap. Redemptions with uncertain delivery or direct
send outcomes count while they can still settle. A separate cap uses the payer's
deposit plus claimable reserve, less all locally unsettled wins across recipients,
including queued wins.

Fixed-price and metered payments use the same collateral rule. Fund at least
one win, with at most a 0.1% chance that payouts exceed available collateral
and at most a 1% reduction in expected payout among accepted batches. Quotes
use the job price or the metered session's ten-second opening fee. On receipt,
Node rechecks the submitted count against collateral and queue capacity,
including for top-ups and batches with no winners. Node credits the batch after
storing its winners. If the winning payouts exceed available collateral, the
payment fails and its ticket nonces cannot be reused.

Set `TicketFaceValue` high enough to cover typical redemption costs on your
chain. The example config uses `2400000000000000` wei (0.0024 ETH), based on
a fixed Arbitrum redemption cost estimate of 0.000012 ETH and a 0.5% gas target.
On Arbitrum One, Node requires a payout above that estimated cost. The redeemer
checks the actual transaction cost estimate again before submitting.

Quotes prefer fewer tickets, up to 100, and larger face values at the same
count. Node searches smaller payouts when the odds cannot encode the required
expected value at the preferred face value. The search is bounded, so unusually
narrow fractional expected value limits can leave a quote unpayable. Metered
tickets target `MeteredTicketSeconds` seconds of quoted usage (default 3), with
odds reduced when needed to fit the collateral limits. The signer bills elapsed
time and carries forward credit. `MaxTicketEV` and `MaxBatchEV` set local ceilings
in wei, defaulting to `3000000000000` and `20000000000000`. A payer can advertise
stricter ceilings in `Livepeer-Payer-Metadata` when opening a session. Node
retains the effective ceilings when refreshing its ticket terms.

On each opening quote and refresh, Node derives the win probability from the
chosen per-ticket expected value divided by the chosen face value. Older releases
used `TicketWinProb` to set a fixed probability. Node accepts that setting for
configuration compatibility only.

`WeiPerUSD` sets a fixed conversion. Alternatively, set `ETHUSDFeed` to a
Chainlink-compatible ETH/USD feed on the payment chain. The feed is checked
every hour; `PriceMaxAge` must be positive and defaults to two hours. Startup
requires a valid observation. Stale rates suspend new sessions; existing
sessions retain their initial price.

See [transaction recovery](payment-recovery.md#orchestrator-transaction-recovery)
for timeouts, replacements and fee settings. Winning tickets wait until payment
parameters expire before redemption exposes their randomness on-chain. Only a
successful, canonical, finalized receipt settles their liability.

Challenges, balances, and replay guards live in memory. After a restart,
clients open new sessions. Winning tickets and transaction identities survive in SQLite.
See [payment recovery](payment-recovery.md) for backup and reconciliation.

## Resource limits

On-chain `/readyz` returns 503 until payment dependencies and the redemption worker
are ready. See [metrics and operational events](metrics.md) for requirements,
app/runner measurements, queue monitoring, and scrape/query examples.

Ticket payments can return HTTP 503 at the node-wide replay limit of 100,000
live records or HTTP 429 at the per-payer limit of 1,000.

The registry accepts up to 256 runners, 1,024 retained apps per runner, 1,024 apps
globally (including draining apps), and 10,000 sessions, with 25 generated
proxies per session. Control requests have 64 admission slots and a five-second
body deadline. Streaming requests have 256 separate slots.

The session channel quota is 1,024 entries, with 256 reserved for runner controls.
Trickle retains five segments per channel, each capped at 10 MB (10,000,000 bytes).
There is no global byte cap; size memory for active channels and segments. See
the [protocol reference](../trickle/README.md) for streaming behavior.

## Use a remote redeemer

Set `RedeemerURL`, `OrchestratorAddress`, and any private `RedeemerGrants` to
forward winning tickets to the redeemer, which holds the gas wallet. Keep the
payment database and chain and pricing settings. Omit local wallet and
transaction settings. See the
[standalone redeemer guide](redeemer.md) for setup, capacity, and recovery.

Remote ticket submission may authenticate with `RedeemerHeadersFile`, an owner-only
regular file using comma-separated `Header: value` entries, for example
`Authorization: Bearer <submission credential>`. `RedeemerHeaders` is also accepted
through secret configuration conventions. These headers are used only for the
configured no-redirect redemption destination and are omitted from printed config.
