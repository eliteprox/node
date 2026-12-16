# Running a reward caller

A reward caller uses a dedicated wallet to call reward each round for one or
more orchestrators. Each orchestrator must authorize the wallet. The service
sends only `rewardForTranscoder` transactions, so no orchestrator key is needed
on the caller machine. It waits for rounds to be initialized; it does not
initialize them.

The wallet must have no bonded stake and must not be a registered or active
orchestrator. The service refuses to start otherwise. If that changes while it
is running, it warns and continues calling reward, but will refuse the next
start. Fund the wallet with ETH for gas.

## Set up

1. On the reward caller machine, create a dedicated wallet and password file;
   see [keystore setup](configuration.md#prepare-a-keystore). Keep the
   orchestrator key off this machine.
2. Where each orchestrator key lives, authorize the wallet. Use `--account` to
   select the orchestrator account and add `--config` if needed; see
   [chain commands](chain.md).

   ```sh
   livepeer chain --account 0xORCHESTRATOR orchestrator reward-caller set 0xREWARD_CALLER_WALLET --submit
   ```

3. Copy [the example configuration](../configs/reward-caller/config.example.toml).
   Set `Orchestrators` to the authorized orchestrator addresses, `KeystoreFile`
   and `KeystorePasswordFile` to the dedicated wallet's files, and `RPCURLFile`
   to a file containing your Arbitrum RPC URL. To keep the wallet's key elsewhere,
   use an [external signer](configuration.md#use-an-external-signer) instead of
   the keystore settings. Start the service:

   ```sh
   livepeer reward-caller --config /etc/livepeer/reward-caller.toml
   ```

At least one listed orchestrator must authorize the wallet at startup. The
service checks every listed orchestrator each poll and skips those that have
not authorized it.

## Probes and metrics

`MetricsListen` serves `/healthz`, `/readyz`, and `/metrics`. Readiness requires
an ETH balance above zero, at least one authorizing orchestrator, and a recent
completed pass. Alert on low gas before the balance reaches zero.

| Metric | Meaning |
| --- | --- |
| `reward_caller_checks_total{orchestrator,outcome}` | Checks by outcome: `rewarded`, `already_rewarded`, `round_not_initialized`, `inactive`, `unauthorized`, `pending`, or `failed`. |
| `reward_caller_last_reward_round{orchestrator}` | Last rewarded round observed at the start of the check. |
| `reward_caller_authorized{orchestrator}` | `1` when the orchestrator authorizes this wallet. |
| `reward_caller_gas_balance_eth` | Wallet ETH balance. |
| `reward_caller_wallet_dedicated` | `1` when the wallet has no bonded stake and is not an orchestrator. Alert on `0`; the next start will be refused. |
| `reward_caller_last_pass_timestamp_seconds` | Completion time of the last pass. |

## Troubleshooting

- **Missing authorization:** If startup fails or an orchestrator reports
  `unauthorized`, run the authorization command in step 2 with its account.
- **Wallet no longer dedicated:** If the dedicated gauge is `0`, check the
  `wallet_check` warning. Unbond its stake if applicable, or switch to a new
  dedicated wallet and authorize it for each orchestrator. Rewards continue
  until restart; fix or replace the wallet before restarting.
- **Low gas:** If the balance is low or `/readyz` fails due to an empty wallet,
  send ETH to it.
- **Round not initialized:** The service waits. Check the round and, if needed,
  initialize it using [chain commands](chain.md#accounts-and-protocol-state).
- **Stuck transaction:** Repeated `pending` outcomes can block rewards for other
  orchestrators. While running, the service can increase the fee up to
  `RewardMaxTxReplacements` times; `RewardMaxFeePerGas` limits the fee if set.
  After a restart, it detects a pending nonce but cannot automatically increase
  the fee for that transaction. If it remains stuck, stop the service, replace
  or cancel the transaction using the dedicated wallet and the same nonce,
  then restart.

For a one-time reward call, see [chain commands](chain.md#earnings-rewards-transfers-and-votes).
