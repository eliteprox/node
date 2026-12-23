# Running discovery

Discovery collects and caches runner inventories from orchestrators and other
discovery sources. It owns no runners and needs no runner or payment credentials.

Copy the [configuration example](../configs/discovery/config.example.toml), set
`Nodes` to your discovery URLs, and run:

```sh
livepeer discovery --config /etc/livepeer/discovery.toml
```

`livepeer-discovery` accepts the same arguments. See
[shared configuration](configuration.md) for environment variables, paths, and
`--print-config`; the default directory is `~/.lpData/offchain/discovery`.

Use `--dump` to query sources once and exit without listeners or refreshes. It writes a
newline-terminated [discovery JSON array](http-api.md#discovery-http) to stdout; diagnostics
go to stderr. Exit 0 includes empty or partial success, and `[]` when no requests are made
(no sources or both advertising switches disabled). Otherwise, it exits 2, possibly with
partial output. `--dump` is CLI-only and conflicts with `--print-config`.

## Sources and cache

Each entry in `Nodes` (`--nodes`) is normally a base URL. Discovery appends
`/discovery` to it, preserving any deployment path. URLs with query parameters
are polled as-is, for example
`https://catalog.example/deployment/discovery?orchestrator=0x1111111111111111111111111111111111111111`.
The same rules apply to the signer's `Orchestrators` (`--orchestrators`).

Duplicate URLs are skipped. Standalone discovery's `--print-config`
replaces source queries with `REDACTED`. Private sources require `Grants`, such
as `127.0.0.1:8935` for a local orchestrator. Redirects and URLs in returned
node metadata are not followed.

Refreshes run at startup and every `RefreshInterval` (default `5m`), with at most
five concurrent requests, a three-second timeout, and a per-response size limit of
`MaxBody` bytes (`--max-body`, default `3145728`, 3 MiB; `0` applies the same
default). Raise it when an aggregate source publishes a larger inventory. HTTPS
uses system trust. A successful response replaces that source's inventory,
including when empty. Failures retain the cached inventory and last successful
query time until `MaxFailedRefreshes` consecutive failures (default `6`). Set `0`
to evict on the first failure. Polling continues after eviction.

Keep configured `Nodes` acyclic, including no self-references. If A queries an
orchestrator and B, while B queries A, peers can circulate a withdrawn runner
indefinitely: peer queries succeed and preserved `observed_at` has no age limit.
Query orchestrators directly or aggregate in one direction. Advertised node
metadata creates no connections.

## HTTP and advertising

The application listens on `127.0.0.1:8939` by default and serves `/discovery`
at the listener root. For public HTTPS, terminate TLS at a reverse proxy.
A proxy exposing a deployment prefix must strip it before forwarding.

`GET /discovery` returns cached runners grouped by their owning orchestrator.
`AdvertiseNodes` prepends a metadata-only entry when successfully queried sources
are available, listing their last successful query times. That entry has no `address`;
discovery has no public identity of its own. See the
[HTTP reference](http-api.md#discovery-http) for the format and duplicate runner
rules. `AdvertiseNodes` and `AdvertiseRunners` default to `true`; disabling either
omits the metadata entry or runner entries, respectively. Disabling both returns
`[]` and stops collection. Responses larger than 3 MiB are served with a
warning, whatever `MaxBody` is: signers reject them unless their own
`DiscoveryMaxBody` is raised to match.

Add `gpu` to return only runners with a matching GPU name, for example
`GET /discovery?gpu=H100`. It matches as the signer's filter does; see
[GPU filters](http-api.md#gpu-filters).

The metrics listener defaults to `127.0.0.1:8940` and serves `/healthz`,
`/readyz`, and `/metrics`, including source health, cached inventory, refresh
results, and `livepeer_discovery_up`. See [metrics and events](metrics.md).
Readiness indicates that the service is running, even with no available sources.
The cache is not persisted.

## Connect a signer

The signer's `Orchestrators` can include discovery and orchestrators:

```toml
Orchestrators = ["http://127.0.0.1:8939"]
DiscoveryGrants = ["127.0.0.1:8939"]
```

The signer supports application, GPU, and orchestrator Ethereum address filters.
Returned runner URLs point to the owning orchestrator.
