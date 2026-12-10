# Running a reward caller

A reward caller calls reward every round for one or more orchestrators from a
dedicated wallet, so no orchestrator key stays unlocked on a machine. It uses
delegated reward calls: each orchestrator authorizes the wallet once, and the
service only ever calls `rewardForTranscoder`, never `reward`.

The wallet must not be a registered or active orchestrator and must hold no
bonded stake. The service refuses to start otherwise. If the wallet gains stake
or becomes an orchestrator while the service runs, it warns every pass and keeps
calling reward, but will not start again until that is fixed. Fund the
wallet with a small amount of ETH for gas. The service does not initialize
rounds; it waits until someone has.

## Set up

The reward caller machine only ever holds the dedicated wallet. The
orchestrator key is used once, in step 2, wherever it already lives; never
copy it to the reward caller machine.

1. On the reward caller machine, create the dedicated wallet with a password
   file; see [keystore setup](configuration.md#prepare-a-keystore).

2. Where the orchestrator key lives, authorize the wallet once per
   orchestrator. `--account` selects the orchestrator if that keystore holds
   several accounts (see [Chain commands](chain.md)):

   ```sh
   livepeer chain --account 0xORCHESTRATOR orchestrator reward-caller set 0xREWARD_CALLER_WALLET --submit
   ```

3. Copy [the example configuration](../configs/reward-caller/config.example.toml)
   and set `Orchestrators` to the orchestrator addresses from step 2 (addresses
   only, no keys), `KeystoreFile` and `KeystorePasswordFile` to the wallet from
   step 1, and `RPCURLFile` to a file holding your Arbitrum RPC URL. Then run:

   ```sh
   livepeer reward-caller --config /etc/livepeer/reward-caller.toml
   ```

Startup needs one listed orchestrator that authorizes the wallet. Every poll
then checks all of them, and one that has not authorized it is skipped.

## Probes and metrics

`MetricsListen` serves `/healthz`, `/readyz`, and `/metrics`. Readiness
requires a positive gas balance, at least one orchestrator that authorizes the
wallet, and a recent pass.

| Metric | Meaning |
| --- | --- |
| `reward_caller_checks_total{orchestrator,outcome}` | One per orchestrator per pass: `rewarded`, `already_rewarded`, `round_not_initialized`, `inactive`, `unauthorized`, `pending`, or `failed`. |
| `reward_caller_last_reward_round{orchestrator}` | Last round rewarded onchain, as read at the start of the pass. |
| `reward_caller_authorized{orchestrator}` | `1` while the orchestrator authorizes this wallet. |
| `reward_caller_gas_balance_eth` | Wallet balance. |
| `reward_caller_wallet_dedicated` | `1` while the wallet is not an orchestrator and holds no bonded stake. Alert on `0`: the next start will be refused. |
| `reward_caller_last_pass_timestamp_seconds` | Completion time of the last pass. |

## Troubleshooting

- **Missing authorization**: the `unauthorized` outcome, a `0` authorized
  gauge, or a startup error. Run the `reward-caller set` command from step 2
  with the orchestrator account.
- **Wallet no longer dedicated**: a `0` dedicated gauge and a `wallet_check`
  warning with `wallet_has_stake` or `wallet_is_orchestrator`. Rewards continue,
  but the next start is refused. Unbond all stake from the wallet, or switch to
  a dedicated wallet.
- **Low gas**: `/readyz` fails or the balance gauge is near zero. Send ETH to
  the wallet.
- **Stuck transaction**: the `pending` outcome repeats. The service sends one
  transaction at a time, including after a restart, and replaces its fee on the
  same nonce up to `RewardMaxTxReplacements` times while the orchestrator still
  needs the reward. Raise `RewardMaxFeePerGas` if it caps the fee. If the
  transaction never confirms, stop the service, replace or cancel it from the
  wallet at the same nonce, then restart.

To call reward once by hand, see [Chain commands](chain.md). Do not schedule
that with the orchestrator wallet; run this service with a dedicated wallet.
