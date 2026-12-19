# Configuration and secrets

Services accept TOML or JSON and reject unknown keys. Migration and recovery
commands read only their relevant settings. Use the
[orchestrator](../configs/orchestrator/config.example.toml),
[signer](../configs/signer/config.example.toml),
[discovery](../configs/discovery/config.example.toml),
[redeemer](../configs/redeemer/config.example.toml),
[reward caller](../configs/reward-caller/config.example.toml), and
[chain](../configs/chain/config.example.toml) examples as starting points.

## Select configuration and storage

Precedence is **CLI > environment > config > default**; empty environment values
are ignored. Select a file with `--config FILE` or the component's `CONFIG`
environment variable. An explicit config can set `Network` and `DataDir`.
`--config=""` disables config discovery.

`Network` defaults to `arbitrum-one-mainnet` for chain, signer, redeemer, reward caller, and the
orchestrator's `redemptions` and `migrate` commands. The orchestrator service
defaults to `offchain`. Arbitrum supplies chain, Controller, and ETH/USD feed
defaults. Custom networks require explicit chain and Controller settings.
Signers and on-chain orchestrators also need a feed or fixed conversion rate.
On-chain orchestrators must select an on-chain network. RPC chain IDs are checked.

Config and storage default to `~/.lpData/<network>/<component>`; accounts use
`~/.lpData/<network>/keystore`. Explicit `DataDir` values are used directly and
move accounts to `<DataDir>/keystore`, even if the value matches the default.
Database filenames default to `payments.sqlite` (orchestrator), `tickets.sqlite`
(redeemer), and `events.sqlite`
(signer). Network names must be nonempty directory names other than `.` or `..`.

Without `--config`, commands load `<DataDir>/config.toml` if present. That file
cannot set `DataDir`; its `Network` must match the flag/environment/default.
An on-chain orchestrator using config discovery therefore needs
`--network arbitrum-one-mainnet`. Explicit configs must exist and determine the
network before default directories are calculated.

Relative input paths use the working directory for CLI/environment values and
the config file's directory for file values. Relative database paths use the
effective datadir; absolute paths stay unchanged. This includes account,
migration, and recovery commands.

## Names and environment variables

All component TOML keys use Go field names, such as `ServiceURL`, `RPCURLFile`,
and `KeystoreFile`. Command-line flags use kebab case. Environment variables use
the component prefix and underscores:

| Component | Prefix | Example |
| --- | --- | --- |
| Orchestrator | `LIVEPEER_ORCHESTRATOR_` | `LIVEPEER_ORCHESTRATOR_BOOTSTRAP_SECRET` |
| Discovery | `LIVEPEER_DISCOVERY_` | `LIVEPEER_DISCOVERY_NODES` |
| Signer | `LIVEPEER_SIGNER_` | `LIVEPEER_SIGNER_RPC_URL` |
| Redeemer | `LIVEPEER_REDEEMER_` | `LIVEPEER_REDEEMER_RPC_URL` |
| Chain | `LIVEPEER_CHAIN_` | `LIVEPEER_CHAIN_RPC_URL` |

Run `livepeer COMPONENT --help` for flags and defaults. Orchestrator, discovery,
redeemer, and chain support `--print-config`:

```sh
livepeer orchestrator --config /etc/livepeer/orchestrator.toml --print-config
```

Output omits secrets, secret file paths, and the static runner file path.
Chain action inputs, transaction switches, `--output`, and `--print-config` are
CLI-only, as are orchestrator `--print-config` and redemption `--submit`.

## Destination grants

Grants allow local, private, or other restricted destinations; public addresses
need none. Permissions apply per purpose, including redirects.

All `*-grants` accept a literal IP, `IP:port` (`[IPv6]:port` for IPv6), or a CIDR
such as `192.168.1.0/24` or `fc00::/7`. A bare IP or CIDR permits any port.
Grants are checked against each resolved IP at connection time.

## Credential files

Supply RPC URLs, bootstrap credentials, keystore passwords, webhook URLs/headers,
and Kafka credentials through file options or direct environment variables.
Direct secret flags and TOML values are rejected. An environment secret cannot
be combined with its file option.

RPC URL, bootstrap, webhook, and Kafka credential files are read as exact bytes,
including trailing newlines. Generate a bootstrap credential without a newline.

```sh
umask 077
openssl rand -hex 32 | tr -d '\n' > runner-bootstrap.secret
```

Set `BootstrapSecretFile` to its absolute path and use the same credential for
initial runner registration. Secret-manager mounts must preserve exact bytes;
URL files require a valid URL without a trailing newline.
Redeemer webhook URL and headers files must be owner-only regular files.

## Ethereum keystores

Chain, signer, redeemer, reward caller, and orchestrators redeeming locally discover geth
accounts in the keystore directory described above. A sole account is selected automatically;
use `Account` / `--account` to select among accounts or `KeystoreFile` /
`--keystore-file` to bypass discovery.

Signing also requires `KeystorePasswordFile` / `--keystore-password-file` or an
environment password. For signer, these are
`LIVEPEER_SIGNER_KEYSTORE_PASSWORD_FILE` and `LIVEPEER_SIGNER_KEYSTORE_PASSWORD`.

Keystore and password files must be regular files readable only by their owner;
`0400` and `0600` are accepted. Secret-manager symlinks are accepted when their
target files meet these requirements. The CLI removes one trailing LF or CRLF
from a keystore password file and preserves all other bytes. Supply an empty
file for a keystore without a password. If the password itself ends with a
newline, set `LIVEPEER_<COMPONENT>_KEYSTORE_PASSWORD` to the exact password and
omit `KeystorePasswordFile`.

Signer, redeemer, reward caller, and orchestrators redeeming locally require these credentials
at startup; chain needs them for submissions and local signing. Credential
changes require a restart or a new chain invocation.

The signer account supplies the TicketBroker deposit and reserve. On-chain
orchestrators set `OrchestratorAddress` to their registered public address
for both local and remote redemption. With local redemption, a dedicated
keystore account signs transactions and pays gas. The node checks that this
account is separate from the recipient and is neither registered nor active
as an orchestrator before unlocking it. Multiple orchestrator processes may
share a redemption key. The chain CLI's account must match its keystore
when signing.
See [transaction recovery](payment-recovery.md).

For remote redemption, configure wallet credentials and transaction options on
the redeemer. In the orchestrator configuration, omit `Account`, `KeystoreFile`,
`KeystorePasswordFile`, `RedeemerTxTimeout`, `RedeemerMaxTxReplacements`, and
`RedeemerMaxFeePerGas`, and unset `LIVEPEER_ORCHESTRATOR_KEYSTORE_PASSWORD` if set.
The orchestrator still needs its RPC, ticket, pricing, and database settings;
see [redeemer setup](redeemer.md#connect-an-orchestrator).

### Prepare a keystore

Choose new keystore and password paths in an existing directory. Creating the
account requires no RPC access.

```sh
umask 077
openssl rand -hex 32 | tr -d '\n' > /path/to/password
livepeer chain account create \
  --keystore-file /path/to/keystore.json \
  --keystore-password-file /path/to/password
```

The command uses geth's standard scrypt settings, saves the keystore with `0600`
permissions, and prints its address (`--output json` for scripts).
`--keystore-file` selects a new path in an existing parent directory; existing
files are never overwritten. No account address is required.

## Local storage and probes

Missing storage directories are created with `0700` permissions; existing
directory permissions are preserved. Keep SQLite files on persistent storage,
and use separate database paths for separate instances.
For signer accounting, use an owner-only parent directory and preserve those
permissions on SQLite's WAL and SHM files during restore.
See [payment recovery](payment-recovery.md) for backup and restart procedures.

Health and metrics endpoints use separate listeners that default to loopback:

| Component | Default application address | Default metrics address |
| --- | --- | --- |
| Orchestrator | `127.0.0.1:8935` | `127.0.0.1:8936` |
| Signer | `127.0.0.1:8937` | `127.0.0.1:8938` |
| Discovery | `127.0.0.1:8939` | `127.0.0.1:8940` |
| Redeemer | `127.0.0.1:8941` | `127.0.0.1:8942` |

```sh
curl -fsS http://127.0.0.1:8936/readyz
curl -fsS http://127.0.0.1:8938/readyz
curl -fsS http://127.0.0.1:8940/readyz
```

All metrics listeners serve `/healthz`, `/readyz`, and `/metrics`. Non-loopback
`Listen` and `MetricsListen` addresses require `unsafe@`, e.g. `unsafe@0.0.0.0:8936`.
See [metrics and operational events](metrics.md) for readiness requirements,
scrape configuration, measurements, and query/alert examples.
