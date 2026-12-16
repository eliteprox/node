// Package rewardcaller runs the standalone delegated reward-calling service.
package rewardcaller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/ethereum/go-ethereum/common"
	"github.com/holiman/uint256"
	"github.com/j0sh/boa/pkg/boa"
	"github.com/livepeer/node/cmd/version"
	"github.com/livepeer/node/destination"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/internal/observability"
	"github.com/livepeer/node/nodeconfig"
	"github.com/spf13/cobra"
)

type Params struct {
	ConfigFile string `name:"config" configfile:"optional-default" basepath:"source" default:"config.toml" boa:"noconfig" descr:"Configuration file; empty disables discovery"`
	nodeconfig.Settings
	MetricsListen           boa.HTTPBind    `default:"127.0.0.1:8943" descr:"Metrics and probe listener"`
	Account                 *common.Address `descr:"Dedicated reward caller wallet; must not be an orchestrator or hold bonded stake"`
	Orchestrators           []string        `optional:"true" descr:"Orchestrator addresses that authorized this wallet as their reward caller"`
	KeystoreFile            string          `basepath:"source" optional:"true" descr:"Encrypted geth reward caller account JSON file"`
	KeystorePassword        *string         `secret:"true" optional:"true" descr:"Keystore decryption password"`
	KeystorePasswordFile    string          `basepath:"source" secretfor:"KeystorePassword" descr:"Owner-only file containing exact password bytes"`
	RPCURL                  *url.URL        `name:"rpc-url" secret:"true" optional:"true"`
	RPCURLFile              string          `basepath:"source" name:"rpc-url-file" secretfor:"RPCURL"`
	ChainID                 *uint64         `min:"1"`
	Controller              *common.Address `name:"controller-address"`
	PollInterval            time.Duration   `default:"1m" descr:"Interval between reward checks"`
	RewardTxTimeout         time.Duration   `default:"5m" descr:"Transaction inclusion timeout"`
	RewardMaxTxReplacements int             `default:"1" min:"0" descr:"Maximum fee replacements per transaction"`
	RewardMaxFeePerGas      *uint256.Int    `descr:"Optional maximum fee in wei per gas"`
	PrintConfig             bool            `optional:"true" boa:"noconfig,noenv" descr:"Print audited redacted TOML configuration"`

	nodeconfig.SigningSettings
}

func (p Params) signerConfig() eth.SignerConfig {
	return eth.SignerConfig{Account: p.Account, KeystoreDir: p.KeystoreDir(), KeystoreFile: p.KeystoreFile, KeystorePassword: p.KeystorePassword, KeystorePasswordFile: p.KeystorePasswordFile, ExternalSigner: p.ExternalSigner.Value, ExternalSignerTimeout: p.ExternalSignerTimeout}
}

// Validate checks the configuration without starting anything.
func (p Params) Validate() error {
	_, err := p.validate()
	return err
}

// validate returns the parsed orchestrator addresses so Serve parses them once.
func (p Params) validate() ([]common.Address, error) {
	if p.Network == "offchain" {
		return nil, errors.New("reward caller requires an on-chain network")
	}
	if p.ChainID == nil || *p.ChainID == 0 || p.Controller == nil || *p.Controller == (common.Address{}) {
		return nil, errors.New("reward caller requires chain-id and controller-address")
	}
	if p.ExternalSigner.Value == nil && p.KeystorePassword == nil && p.KeystorePasswordFile == "" {
		return nil, errors.New("reward caller requires a keystore password or password file, or an external signer")
	}
	if err := p.signerConfig().Validate(); err != nil {
		return nil, err
	}
	if !p.MetricsListen.IsValid() {
		return nil, errors.New("metrics-listen requires an IP:port address")
	}
	if err := destination.ValidateURL(p.RPCURL); err != nil {
		return nil, errors.New("reward caller requires a valid RPC URL")
	}
	orchestrators, err := p.orchestrators()
	if err != nil {
		return nil, err
	}
	if p.PollInterval < time.Second || p.RewardTxTimeout <= 0 || p.RewardMaxTxReplacements < 0 {
		return nil, errors.New("poll interval must be at least 1s; transaction timeout must be positive and replacements nonnegative")
	}
	if p.RewardMaxFeePerGas != nil && p.RewardMaxFeePerGas.IsZero() {
		return nil, errors.New("maximum reward fee must be positive")
	}
	return orchestrators, nil
}

func (p Params) orchestrators() ([]common.Address, error) {
	if len(p.Orchestrators) == 0 {
		return nil, errors.New("reward caller requires at least one orchestrator address")
	}
	addresses := make([]common.Address, 0, len(p.Orchestrators))
	for _, text := range p.Orchestrators {
		if !common.IsHexAddress(text) || common.HexToAddress(text) == (common.Address{}) {
			return nil, fmt.Errorf("invalid orchestrator address %q", text)
		}
		address := common.HexToAddress(text)
		if slices.Contains(addresses, address) {
			return nil, fmt.Errorf("duplicate orchestrator address %s", address)
		}
		addresses = append(addresses, address)
	}
	return addresses, nil
}

func Root(out, errOut io.Writer) *cobra.Command {
	p := new(Params)
	cmd := nodeconfig.Command("reward-caller", nodeconfig.Mainnet, boa.Cmd[Params]{Use: "livepeer-reward-caller", Short: "Standalone delegated reward caller", Version: version.String(), Params: p, RejectUnknown: true, Args: cobra.NoArgs,
		PostConfigFuncCtx: func(ctx *boa.HookContext, p *Params, _ *cobra.Command, _ []string) error {
			if p.Network == nodeconfig.Mainnet {
				nodeconfig.Default(ctx, &p.ChainID, new(uint64(42161)))
				nodeconfig.Default(ctx, &p.Controller, new(nodeconfig.Controller))
			}
			return nil
		}, RunFuncCtxE: func(ctx *boa.HookContext, p *Params, cmd *cobra.Command, _ []string) error {
			if p.PrintConfig {
				values := map[string]any{"Network": p.Network, "MetricsListen": p.MetricsListen.String(), "Account": p.Account, "Orchestrators": p.Orchestrators, "ChainID": p.ChainID, "Controller": p.Controller, "PollInterval": p.PollInterval.String(), "RewardTxTimeout": p.RewardTxTimeout.String(), "RewardMaxTxReplacements": p.RewardMaxTxReplacements, "RewardMaxFeePerGas": p.RewardMaxFeePerGas}
				maps.Copy(values, p.SigningSettings.Audit())
				return toml.NewEncoder(cmd.OutOrStdout()).Encode(values)
			}
			return Serve(cmd.Context(), *p, cmd.ErrOrStderr())
		}}, &p.ConfigFile).ToCobra()
	cmd.SetOut(out)
	cmd.SetErr(errOut)
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	cmd.InitDefaultCompletionCmd()
	return cmd
}

func authorizationHint(wallet common.Address) string {
	return fmt.Sprintf("run 'livepeer chain orchestrator reward-caller set %s --submit' with the orchestrator wallet", wallet.Hex())
}

func Serve(parent context.Context, p Params, logOut io.Writer) (result error) {
	orchestrators, err := p.validate()
	if err != nil {
		return boa.NewUserInputError(err)
	}
	ctx, cancel := signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	logger := slog.New(slog.NewTextHandler(logOut, nil)).With("component", "reward-caller")
	metrics := observability.New("reward-caller")
	key, err := eth.OpenSigner(ctx, p.signerConfig())
	if err != nil {
		return fmt.Errorf("open reward caller wallet: %w", err)
	}
	wallet := key.Address()
	if slices.Contains(orchestrators, wallet) {
		return fmt.Errorf("reward caller wallet %s is a configured orchestrator; use a dedicated wallet", wallet)
	}
	rpc, err := eth.NewRPC(p.RPCURL, nil)
	if err != nil {
		return err
	}
	defer rpc.Close()
	rpc.SetObserver(metrics.RPC)
	id := new(big.Int).SetUint64(*p.ChainID)
	if err = rpc.CheckChainID(ctx, id); err != nil {
		return err
	}
	contracts, err := eth.NewContracts(rpc, *p.Controller)
	if err != nil {
		return err
	}
	if p.RewardMaxFeePerGas != nil {
		contracts.MaxFeePerGas = p.RewardMaxFeePerGas.ToBig()
	}
	if err = contracts.CheckDedicatedWallet(ctx, wallet); err != nil {
		return fmt.Errorf("check dedicated reward caller wallet: %w", err)
	}
	// One confirmed authorization is enough to start; polling checks every target.
	snapshot, err := contracts.Inspect(ctx)
	if err != nil {
		return err
	}
	var lookupErr error
	authorized := false
	for _, orchestrator := range orchestrators {
		reward, err := snapshot.Call(ctx, "bondingManager", "transcoderToRewardCaller", orchestrator)
		if err != nil {
			lookupErr = err
			logger.Warn("authorization lookup failed", "event", "authorization_lookup", "orchestrator", orchestrator, "error_kind", observability.ErrorKind(err))
			continue
		}
		caller, ok := reward[0].(common.Address)
		if !ok {
			return errors.New("invalid reward caller result")
		}
		if authorized = caller == wallet; authorized {
			break
		}
	}
	if !authorized {
		if lookupErr != nil {
			return fmt.Errorf("read reward callers: %w", lookupErr)
		}
		return fmt.Errorf("no configured orchestrator authorizes %s as its reward caller; %s", wallet, authorizationHint(wallet))
	}
	contracts.BeforeBroadcast = broadcastPolicy(contracts, id)
	caller := &protocol{Contracts: contracts, key: key, chainID: id, wait: eth.WaitOptions{Timeout: p.RewardTxTimeout, MaxReplacements: uint64(p.RewardMaxTxReplacements)}}

	// A pass may wait for every transaction, including fee replacements.
	staleAfter := 2*p.PollInterval + time.Duration(len(orchestrators)*(p.RewardMaxTxReplacements+1))*p.RewardTxTimeout
	var status struct {
		sync.Mutex
		completed time.Time
		ready     bool
	}
	isReady := func() bool {
		status.Lock()
		defer status.Unlock()
		return status.ready && time.Since(status.completed) < staleAfter
	}
	metricListener, err := net.Listen("tcp", p.MetricsListen.String())
	if err != nil {
		return err
	}
	defer metricListener.Close()
	probe := http.NewServeMux()
	probe.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	probe.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !isReady() {
			http.Error(w, "reward caller dependencies unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ready\n")
	})
	probe.Handle("GET /metrics", metrics.Handler())
	server := &http.Server{Handler: probe, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 1 << 16, MaxHeaderValueCount: 128}
	var workers sync.WaitGroup
	errs := make(chan error, 1)
	workers.Go(func() { errs <- server.Serve(metricListener) })
	workers.Go(func() {
		ticker := time.NewTicker(p.PollInterval)
		defer ticker.Stop()
		previous := map[common.Address]string{}
		for {
			work := eth.WithRPCWork(ctx, "background")
			check, done := context.WithTimeout(work, 30*time.Second)
			walletErr := contracts.CheckDedicatedWallet(check, wallet)
			done()
			// After startup the wallet policy only warns. Skipping rewards would not
			// protect a key that is already unlocked here, and would cost every
			// orchestrator its round.
			switch {
			case walletErr == nil:
				metrics.Gauge("reward_caller_wallet_dedicated", nil).Set(1)
			case errors.Is(walletErr, eth.ErrDedicatedWalletIsOrchestrator), errors.Is(walletErr, eth.ErrDedicatedWalletHasStake):
				reason := "wallet_has_stake"
				if errors.Is(walletErr, eth.ErrDedicatedWalletIsOrchestrator) {
					reason = "wallet_is_orchestrator"
				}
				metrics.Gauge("reward_caller_wallet_dedicated", nil).Set(0)
				logger.Warn("reward caller wallet is no longer dedicated; still calling reward, but the next start will refuse it", "event", "wallet_check", "error_kind", reason, "fix", "unbond all stake from "+wallet.Hex()+" or switch to a dedicated wallet")
			default:
				logger.Warn("reward caller wallet check failed", "event", "wallet_check", "error_kind", observability.ErrorKind(walletErr))
			}
			ready := false
			// Orchestrators are checked in order so the wallet's transactions stay sequential.
			for _, orchestrator := range orchestrators {
				r := rewardOne(work, caller, wallet, orchestrator)
				labels := observability.Labels{"orchestrator": r.Orchestrator.Hex()}
				metrics.Add("reward_caller_checks_total", 1, labels.With("outcome", r.Outcome))
				if r.Round != nil {
					metrics.Gauge("reward_caller_authorized", labels).Set(observability.Bool(r.Outcome != outcomeUnauthorized))
					ready = ready || r.Outcome != outcomeUnauthorized
				}
				if r.LastRewardRound != nil {
					metrics.Gauge("reward_caller_last_reward_round", labels).Set(float64(r.LastRewardRound.Uint64()))
				}
				logResult(logger, r, previous[r.Orchestrator], wallet)
				previous[r.Orchestrator] = r.Outcome
			}
			check, done = context.WithTimeout(work, 15*time.Second)
			balance, balanceErr := rpc.BalanceAt(check, wallet, nil)
			done()
			funded := balanceErr == nil && balance.Sign() > 0
			if balanceErr == nil {
				metrics.Gauge("reward_caller_gas_balance_eth", nil).Set(observability.ETH(new(big.Rat).SetInt(balance)))
			}
			status.Lock()
			status.completed = time.Now()
			status.ready = ready && funded
			status.Unlock()
			metrics.Gauge("reward_caller_last_pass_timestamp_seconds", nil).Set(float64(time.Now().Unix()))
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
	logger.Info("reward caller started", "event", "started", "wallet", wallet, "orchestrators", len(orchestrators), "metrics_listen", p.MetricsListen)
	select {
	case <-ctx.Done():
	case err := <-errs:
		if !errors.Is(err, http.ErrServerClosed) {
			result = err
		}
	}
	cancel()
	shutdown, done := context.WithTimeout(context.Background(), 15*time.Second)
	defer done()
	if err = server.Shutdown(shutdown); err != nil {
		result = errors.Join(result, err)
		_ = server.Close()
	}
	workers.Wait()
	return result
}

// logResult logs transactions and failures every time, and steady states only
// when they change, so a skipped orchestrator does not log every poll.
func logResult(logger *slog.Logger, r rewardCheck, previous string, wallet common.Address) {
	attrs := []any{"event", "reward_check", "orchestrator", r.Orchestrator, "outcome", r.Outcome}
	if r.Round != nil {
		attrs = append(attrs, "round", r.Round.String())
	}
	switch r.Outcome {
	case outcomeRewarded:
		logger.Info("called reward", append(attrs, "transaction", r.Transaction)...)
	case outcomeFailed:
		if r.Transaction != (common.Hash{}) {
			attrs = append(attrs, "transaction", r.Transaction)
		}
		logger.Error("reward check failed", append(attrs, "stage", failureStage(r.Err), "error_kind", observability.ErrorKind(r.Err))...)
	case outcomeUnauthorized:
		if previous != r.Outcome {
			logger.Warn("orchestrator has not authorized this wallet; skipping it", append(attrs, "fix", authorizationHint(wallet))...)
		}
	default:
		if previous != r.Outcome {
			logger.Info("reward state changed", attrs...)
		}
	}
}
