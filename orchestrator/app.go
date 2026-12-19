package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/BurntSushi/toml"
	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/holiman/uint256"
	"github.com/j0sh/boa/pkg/boa"
	"github.com/livepeer/node/cmd/version"
	"github.com/livepeer/node/destination"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/internal/observability"
	"github.com/livepeer/node/nodeconfig"
	"github.com/livepeer/node/nodeconfig/migrations"
	"github.com/livepeer/node/pm"
	"github.com/livepeer/node/redemption"
	"github.com/spf13/cobra"
)

type Params struct {
	ConfigFile string `name:"config" configfile:"optional-default" basepath:"source" default:"config.toml" boa:"noconfig" descr:"Configuration file; empty disables discovery"`
	nodeconfig.Settings
	Account                   *ethcommon.Address `descr:"Local redemption wallet address"`
	OrchestratorAddress       *ethcommon.Address `descr:"Registered orchestrator address receiving tickets"`
	ETHUSDFeed                *ethcommon.Address `name:"eth-usd-feed" descr:"ETH/USD oracle address, alternative to a fixed wei-per-usd rate"`
	PriceMaxAge               time.Duration      `default:"2h" descr:"Maximum age of the oracle observation"`
	Listen                    boa.HTTPBind       `default:"127.0.0.1:8935" descr:"Public HTTP listener"`
	MetricsListen             boa.HTTPBind       `default:"127.0.0.1:8936" descr:"Metrics listener"`
	ServiceURL                boa.Text[*url.URL] `optional:"true" descr:"Public orchestrator base URL; defaults to http://listen"`
	APIOriginURL              boa.Text[*url.URL] `optional:"true" descr:"Client API Host as a URL; defaults to service-url"`
	RunnerServiceURL          boa.Text[*url.URL] `optional:"true" descr:"Runner-facing base URL for callbacks and trickle; defaults to service-url"`
	ProxyURLTemplate          string             `optional:"true" descr:"Generated proxy URL with {proxy} in a hostname label or final path segment"`
	ExcludedHeaders           []string           `optional:"true" descr:"Headers to remove from app requests; a trailing * matches a prefix"`
	ExcludedCookies           []string           `optional:"true" descr:"Cookie names to remove from app requests; matching is case-sensitive"`
	BootstrapSecret           string             `secret:"true" optional:"true" descr:"Dynamic runner bootstrap credential"`
	BootstrapSecretFile       string             `basepath:"source" secretfor:"BootstrapSecret" descr:"File containing runner bootstrap credential"`
	RunnerConfig              string             `basepath:"source" optional:"true" file:"true" descr:"Static runner TOML path"`
	RedeemerURL               *url.URL           `name:"redeemer-url" optional:"true" descr:"Remote winning-ticket redeemer base URL"`
	RedeemerHeaders           nodeconfig.Headers `optional:"true" secret:"true" descr:"Headers authenticating winning-ticket submission"`
	RedeemerHeadersFile       string             `basepath:"source" secretfor:"RedeemerHeaders" descr:"Owner-only ticket submission headers file"`
	RedeemerGrants            []string           `optional:"true" descr:"Private remote redeemer IP[:port] or CIDR grants"`
	MaxPendingTickets         int                `default:"100000" min:"1" descr:"Maximum unsettled winning tickets"`
	MaxTicketsPerRecipient    int                `default:"10000" min:"1" descr:"Maximum unsettled tickets per recipient"`
	RedeemerDB                string             `optional:"true" file:"optional"`
	KeystoreFile              string             `basepath:"source" optional:"true" descr:"Encrypted geth redemption account JSON file"`
	KeystorePassword          *string            `secret:"true" optional:"true" descr:"Keystore decryption password"`
	KeystorePasswordFile      string             `basepath:"source" secretfor:"KeystorePassword,trim" descr:"Owner-only keystore password file"`
	RPCURL                    *url.URL           `name:"rpc-url" secret:"true" optional:"true"`
	RPCURLFile                string             `basepath:"source" name:"rpc-url-file" secretfor:"RPCURL"`
	ChainID                   *uint64            `min:"1"`
	RedeemerTxTimeout         time.Duration      `default:"5m" descr:"Inclusion timeout for each redemption transaction attempt"`
	RedeemerMaxTxReplacements int                `default:"1" min:"0" descr:"Maximum fee replacements per redemption attempt"`
	RedeemerMaxFeePerGas      *uint256.Int       `descr:"Optional maximum redemption fee in wei per gas"`
	Controller                *ethcommon.Address `name:"controller-address"`
	WeiPerUSD                 *big.Rat
	TicketFaceValue           *uint256.Int
	TicketWinProb             *uint256.Int  `optional:"true" descr:"Legacy setting accepted for compatibility"`
	MaxTicketEV               *big.Rat      `name:"max-ticket-ev" descr:"Maximum quoted EV per ticket in wei; defaults to the stock signer limit"`
	MaxBatchEV                *big.Rat      `name:"max-batch-ev" descr:"Maximum quoted EV per payment batch in wei; defaults to the stock signer limit"`
	MeteredTicketSeconds      *int64        `min:"1" descr:"Seconds of quoted usage per metered ticket; defaults to 3"`
	PayerDepositMultiplier    *int64        `min:"1" descr:"Signer deposit multiplier; defaults to 1"`
	RunnerGrants              []string      `optional:"true" descr:"Private runner IP[:port] or CIDR grants"`
	SessionProxyGrants        []string      `optional:"true" descr:"Private session proxy IP[:port] or CIDR grants"`
	HealthGrants              []string      `optional:"true" descr:"Private static runner health IP[:port] or CIDR grants"`
	HeartbeatInterval         time.Duration `default:"5s" descr:"Runner heartbeat interval"`
	HeartbeatTTL              time.Duration `default:"30s" descr:"Runner heartbeat expiry"`
	DrainTimeout              time.Duration `default:"12h" descr:"Maximum app drain time after withdrawal, from 0 to 12h; zero ends work immediately"`
	SessionIdleTimeout        time.Duration `default:"30s" descr:"Idle time before releasing a persistent session (0 disables expiry)"`
	PrintConfig               bool          `optional:"true" boa:"noconfig,noenv" descr:"Print audited redacted TOML configuration"`
}

func (p Params) paymentsRequested() bool {
	return p.RedeemerURL != nil || p.Account != nil || p.OrchestratorAddress != nil || p.KeystoreFile != "" || p.KeystorePassword != nil || p.KeystorePasswordFile != "" || p.RedeemerDB != "" || p.RPCURL != nil || p.RPCURLFile != "" || p.ChainID != nil || p.Controller != nil || p.WeiPerUSD != nil || p.ETHUSDFeed != nil || p.TicketFaceValue != nil || p.TicketWinProb != nil || p.RedeemerMaxFeePerGas != nil ||
		p.MaxTicketEV != nil || p.MaxBatchEV != nil || p.MeteredTicketSeconds != nil || p.PayerDepositMultiplier != nil
}

func (p Params) ticketSizing() TicketSizing {
	sizing := TicketSizing{PayerPolicy: pm.DefaultPayerPolicy(), MeteredTicketSeconds: 3}
	if p.ChainID != nil && *p.ChainID == 42161 {
		sizing.MinFaceValue = arbitrumRedemptionFeeWei + 1
	}
	if p.MaxTicketEV != nil {
		sizing.MaxTicketEV = p.MaxTicketEV
	}
	if p.MaxBatchEV != nil {
		sizing.MaxBatchEV = p.MaxBatchEV
	}
	if p.MeteredTicketSeconds != nil {
		sizing.MeteredTicketSeconds = *p.MeteredTicketSeconds
	}
	if p.PayerDepositMultiplier != nil {
		sizing.DepositMultiplier = *p.PayerDepositMultiplier
	}
	return sizing
}

func (p Params) Validate() error {
	if _, err := p.RedeemerHeaders.MarshalText(); err != nil {
		return errors.New("invalid redemption submission headers")
	}
	if (len(p.RedeemerHeaders) > 0 || p.RedeemerHeadersFile != "") && p.RedeemerURL == nil {
		return errors.New("redemption submission headers require remote redemption")
	}
	if p.RedeemerHeadersFile != "" {
		info, err := os.Stat(p.RedeemerHeadersFile)
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			return errors.New("redemption header file must be an owner-only regular file")
		}
	}

	if p.BootstrapSecret == "" && p.RunnerConfig == "" {
		return errors.New("bootstrap secret or static runner config is required: set LIVEPEER_ORCHESTRATOR_BOOTSTRAP_SECRET, supply --bootstrap-secret-file (or LIVEPEER_ORCHESTRATOR_BOOTSTRAP_SECRET_FILE), or supply --runner-config (or LIVEPEER_ORCHESTRATOR_RUNNER_CONFIG) with a static runner TOML file")
	}
	if p.paymentsRequested() {
		if p.Network == "offchain" {
			return errors.New("on-chain ticket redemption requires an explicit --network (or LIVEPEER_ORCHESTRATOR_NETWORK), e.g. '--network arbitrum-one-mainnet'")
		}
		if p.OrchestratorAddress == nil || *p.OrchestratorAddress == (ethcommon.Address{}) {
			return errors.New("on-chain ticket redemption requires --orchestrator-address (OrchestratorAddress) set to your registered public address")
		}
		if p.RedeemerDB == "" || p.RPCURL == nil || p.ChainID == nil || p.Controller == nil || (p.WeiPerUSD == nil && p.ETHUSDFeed == nil) || p.TicketFaceValue == nil {
			return errors.New("on-chain ticket redemption requires --redeemer-db, LIVEPEER_ORCHESTRATOR_RPC_URL or --rpc-url-file, --chain-id, --controller-address, --wei-per-usd or --eth-usd-feed, and --ticket-face-value")
		}
		if p.RedeemerURL != nil {
			if _, err := redemption.RedeemerURL(p.RedeemerURL); err != nil {
				return err
			}
			if _, err := destination.New("redeemer", p.RedeemerGrants); err != nil {
				return err
			}
			if p.Account != nil || p.KeystoreFile != "" || p.KeystorePassword != nil || p.KeystorePasswordFile != "" || p.RedeemerMaxFeePerGas != nil {
				return errors.New("remote redemption does not use local wallet or transaction settings")
			}
		} else if p.KeystorePassword == nil && p.KeystorePasswordFile == "" {
			return errors.New("local redemption requires --keystore-password-file or LIVEPEER_ORCHESTRATOR_KEYSTORE_PASSWORD for the dedicated gas wallet")
		}
		if *p.Controller == (ethcommon.Address{}) {
			return errors.New("--controller-address must be a nonempty Ethereum address")
		}
		if *p.ChainID == 0 || p.TicketFaceValue.IsZero() {
			return errors.New("--chain-id and --ticket-face-value must be positive")
		}
		if p.TicketWinProb != nil && (p.TicketWinProb.IsZero() || p.TicketWinProb.Eq(new(uint256.Int).SetAllOne())) {
			return errors.New("--ticket-win-prob must be less than 2^256 - 1 and positive")
		}
		if err := p.ticketSizing().validate(); err != nil {
			return err
		}
		if p.RedeemerTxTimeout <= 0 || p.RedeemerMaxTxReplacements < 0 {
			return errors.New("--redeemer-tx-timeout must be positive and --redeemer-max-tx-replacements must be nonnegative")
		}
		if p.RedeemerMaxFeePerGas != nil && p.RedeemerMaxFeePerGas.IsZero() {
			return errors.New("--redeemer-max-fee-per-gas must be positive")
		}
		if p.ETHUSDFeed != nil {
			if p.WeiPerUSD != nil || *p.ETHUSDFeed == (ethcommon.Address{}) || p.PriceMaxAge <= 0 {
				return errors.New("--eth-usd-feed requires a nonempty Ethereum address, positive --price-max-age and no fixed --wei-per-usd")
			}
		} else if p.WeiPerUSD.Sign() <= 0 {
			return errors.New("--wei-per-usd must be positive")
		}
		if err := destination.ValidateURL(p.RPCURL); err != nil {
			return fmt.Errorf("invalid payment RPC URL (LIVEPEER_ORCHESTRATOR_RPC_URL or --rpc-url-file): %w", err)
		}
	}
	if err := validateProxyTemplate(p.ProxyURLTemplate); err != nil {
		return fmt.Errorf("invalid --proxy-url-template: %w", err)
	}
	if err := validateExcludedHeaders(p.ExcludedHeaders); err != nil {
		return err
	}
	if err := validateExcludedCookies(p.ExcludedCookies); err != nil {
		return err
	}
	if !p.Listen.IsValid() || !p.MetricsListen.IsValid() {
		return errors.New("--listen and --metrics-listen require IP:port addresses")
	}
	for _, endpoint := range []struct {
		name string
		url  *url.URL
	}{{"service-url", p.ServiceURL.Value}, {"runner-service-url", p.RunnerServiceURL.Value}} {
		if endpoint.name == "runner-service-url" && endpoint.url == nil {
			continue
		}
		if u := endpoint.url; destination.ValidateURL(u) != nil || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return fmt.Errorf("--%s must be an absolute HTTP or HTTPS URL without credentials, query or fragment", endpoint.name)
		}
	}
	if u := p.APIOriginURL.Value; u != nil {
		if destination.ValidateURL(u) != nil || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return errors.New("--api-origin-url must be an absolute HTTP or HTTPS URL without credentials, path, query or fragment")
		}
	}
	if p.HeartbeatInterval <= 0 || p.HeartbeatTTL <= p.HeartbeatInterval {
		return errors.New("--heartbeat-interval must be positive and --heartbeat-ttl must be greater than --heartbeat-interval")
	}
	if p.DrainTimeout < 0 || p.DrainTimeout > maxDrainTimeout {
		return errors.New("--drain-timeout must be between 0 and 12h")
	}
	if err := validateSessionIdleTimeout(p.SessionIdleTimeout); err != nil {
		return err
	}
	for _, item := range []struct {
		purpose string
		grants  []string
	}{{"--runner-grants", p.RunnerGrants}, {"--session-proxy-grants", p.SessionProxyGrants}, {"--health-grants", p.HealthGrants}} {
		if _, err := destination.New(item.purpose, item.grants); err != nil {
			return err
		}
	}
	return nil
}

func validateSessionIdleTimeout(timeout time.Duration) error {
	if timeout < 0 {
		return errors.New("--session-idle-timeout must be nonnegative")
	}
	return nil
}

func validateExcludedCookies(names []string) error {
	for _, name := range names {
		if err := (&http.Cookie{Name: name}).Valid(); err != nil {
			return fmt.Errorf("invalid --excluded-cookies entry %q: %w", name, err)
		}
	}
	return nil
}

func validateExcludedHeaders(patterns []string) error {
	for _, pattern := range patterns {
		name := strings.TrimSuffix(pattern, "*")
		if name == "" || strings.Contains(name, "*") {
			return fmt.Errorf("invalid --excluded-headers entry %q: expected a header name with an optional trailing *", pattern)
		}
		for _, c := range name {
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || strings.ContainsRune("!#$%&'+-.^_`|~", c)) {
				return fmt.Errorf("invalid --excluded-headers entry %q: invalid header name", pattern)
			}
		}
	}
	return nil
}

func Root(out, errOut io.Writer) *cobra.Command {
	params := new(Params)
	cmd := nodeconfig.Command("orchestrator", "offchain", boa.Cmd[Params]{
		Use: "livepeer-orchestrator", Short: "Standalone Live Runner orchestrator", Version: version.String(),
		Params: params, RejectUnknown: true,
		PostConfigFuncCtx: func(ctx *boa.HookContext, p *Params, _ *cobra.Command, _ []string) error {
			nodeconfig.Default(ctx, &p.ServiceURL, boa.Text[*url.URL]{Value: &url.URL{Scheme: "http", Host: p.Listen.String()}})
			if p.RedeemerURL != nil {
				for _, field := range []any{&p.RedeemerTxTimeout, &p.RedeemerMaxTxReplacements} {
					if ctx.HasInput(field) {
						return boa.NewUserInputError(errors.New("remote redemption does not use local transaction settings"))
					}
				}
			}
			if p.paymentsRequested() {
				if p.Network == nodeconfig.Mainnet {
					nodeconfig.Default(ctx, &p.ChainID, new(uint64(42161)))
					nodeconfig.Default(ctx, &p.Controller, new(nodeconfig.Controller))
					if p.WeiPerUSD == nil {
						nodeconfig.Default(ctx, &p.ETHUSDFeed, new(nodeconfig.ETHUSDFeed))
					}
				}
				nodeconfig.Default(ctx, &p.RedeemerDB, "payments.sqlite")
			}
			return nil
		},
		Args: cobra.NoArgs,
		RunFuncCtxE: func(ctx *boa.HookContext, p *Params, cmd *cobra.Command, _ []string) error {
			if p.PrintConfig {
				if err := validateSessionIdleTimeout(p.SessionIdleTimeout); err != nil {
					return boa.NewUserInputError(err)
				}
				return printConfig(ctx, p, cmd.OutOrStdout())
			}
			if err := p.Validate(); err != nil {
				return boa.NewUserInputError(err)
			}
			return Serve(cmd.Context(), *p, cmd.ErrOrStderr())
		},
	}, &params.ConfigFile).ToCobra()
	cmd.SetOut(out)
	cmd.SetErr(errOut)
	cmd.SilenceUsage = true
	cmd.SilenceErrors = true
	type storageParams struct {
		ConfigFile string `persistent:"true" name:"config" configfile:"optional-default" basepath:"source" default:"config.toml" boa:"noconfig"`
		nodeconfig.PersistentSettings
		RedeemerDB string `persistent:"true" file:"optional" default:"payments.sqlite"`
	}
	storage := new(storageParams)
	migrate := migrations.Command(nodeconfig.Command("orchestrator", nodeconfig.Mainnet, boa.Cmd[storageParams]{Params: storage}, &storage.ConfigFile), &storage.RedeemerDB, redemption.MigrationFiles, redemption.OpenDatabase)
	cmd.AddCommand(redemption.Command("orchestrator", "payments.sqlite"), migrate)
	cmd.InitDefaultCompletionCmd()
	return cmd
}

func printConfig(ctx *boa.HookContext, p *Params, out io.Writer) error {
	// Only audited fields are printed; secrets and sensitive paths stay omitted.
	values := map[string]any{
		"Network": &p.Network, "Account": &p.Account, "OrchestratorAddress": &p.OrchestratorAddress,
		"Listen": &p.Listen, "MetricsListen": &p.MetricsListen,
		"ExcludedHeaders": &p.ExcludedHeaders, "ExcludedCookies": &p.ExcludedCookies,
		"RunnerGrants": &p.RunnerGrants, "SessionProxyGrants": &p.SessionProxyGrants, "HealthGrants": &p.HealthGrants,
		"HeartbeatInterval": &p.HeartbeatInterval, "HeartbeatTTL": &p.HeartbeatTTL,
		"DrainTimeout": &p.DrainTimeout, "SessionIdleTimeout": &p.SessionIdleTimeout,
		"RedeemerTxTimeout": &p.RedeemerTxTimeout, "RedeemerMaxTxReplacements": &p.RedeemerMaxTxReplacements,
		"RedeemerURL": &p.RedeemerURL, "RedeemerGrants": &p.RedeemerGrants, "MaxPendingTickets": &p.MaxPendingTickets, "MaxTicketsPerRecipient": &p.MaxTicketsPerRecipient, "RedeemerDB": &p.RedeemerDB, "ChainID": &p.ChainID, "RedeemerMaxFeePerGas": &p.RedeemerMaxFeePerGas,
		"Controller": &p.Controller, "WeiPerUSD": &p.WeiPerUSD, "ETHUSDFeed": &p.ETHUSDFeed,
		"PriceMaxAge": &p.PriceMaxAge, "TicketFaceValue": &p.TicketFaceValue, "TicketWinProb": &p.TicketWinProb,
		"MaxTicketEV": &p.MaxTicketEV, "MaxBatchEV": &p.MaxBatchEV,
		"MeteredTicketSeconds": &p.MeteredTicketSeconds, "PayerDepositMultiplier": &p.PayerDepositMultiplier,
	}
	for name, ptr := range values {
		if !ctx.HasValue(ptr) {
			delete(values, name)
		}
	}
	return toml.NewEncoder(out).Encode(values)
}

func loadStatic(path string, registry *Registry) error {
	if path == "" {
		return nil
	}
	var config struct {
		Runners []StaticRunner
	}
	meta, err := toml.DecodeFile(path, &config)
	if err != nil {
		return err
	}
	if len(meta.Undecoded()) > 0 {
		return fmt.Errorf("unknown static runner keys: %v", meta.Undecoded())
	}
	for _, item := range config.Runners {
		if err := registry.AddStatic(item); err != nil {
			return err
		}
	}
	return nil
}

func Serve(parent context.Context, p Params, logOut io.Writer) (result error) {
	if p.MaxPendingTickets == 0 {
		p.MaxPendingTickets = 100000
	}
	if p.MaxTicketsPerRecipient == 0 {
		p.MaxTicketsPerRecipient = 10000
	}
	if err := p.Validate(); err != nil {
		return err
	}
	runnerPolicy, err := destination.New("runner", p.RunnerGrants)
	if err != nil {
		return err
	}
	proxyPolicy, err := destination.New("session-proxy", p.SessionProxyGrants)
	if err != nil {
		return err
	}
	healthPolicy, err := destination.New("static-runner-health", p.HealthGrants)
	if err != nil {
		return err
	}
	registry := NewRegistry(p.BootstrapSecret, p.ServiceURL.String(), p.HeartbeatInterval, p.HeartbeatTTL)
	registry.drainTimeout = p.DrainTimeout
	registry.idleTimeout = p.SessionIdleTimeout
	registry.runnerService = strings.TrimRight(p.RunnerServiceURL.String(), "/")
	var engine *PaymentEngine
	var redeemerDB *RedeemerDB
	var redemptionWorker *redemption.Worker
	var paymentChain eth.PaymentChain
	var observedChain eth.PaymentChain
	var redeemerKey *eth.Key
	var paymentChainID *big.Int
	if p.paymentsRequested() {
		registry.SetWeiPerUSD(p.WeiPerUSD)
		recipient := *p.OrchestratorAddress
		var wallet ethcommon.Address
		if p.RedeemerURL == nil {
			p.KeystoreFile, wallet, err = eth.SelectKeystore(p.KeystoreDir(), p.KeystoreFile, p.Account)
			if err != nil {
				return fmt.Errorf("select local redemption keystore (check --keystore-file or --data-dir and --account): %w", err)
			}
			if p.Account != nil && *p.Account != wallet {
				return errors.New("--account does not match the local redemption keystore address")
			}
			if wallet == recipient {
				return errors.New("local redemption keystore matches --orchestrator-address. Select a dedicated gas wallet with --keystore-file or --account")
			}
		}
		rpc, err := eth.NewRPC(p.RPCURL, nil)
		if err != nil {
			return fmt.Errorf("configure payment RPC (LIVEPEER_ORCHESTRATOR_RPC_URL or --rpc-url-file): %w", err)
		}
		defer rpc.Close()
		rpc.SetObserver(registry.metrics.RPC)
		paymentChainID = new(big.Int).SetUint64(*p.ChainID)
		if err := rpc.CheckChainID(parent, paymentChainID); err != nil {
			return fmt.Errorf("verify payment RPC chain ID (check LIVEPEER_ORCHESTRATOR_RPC_URL or --rpc-url-file, --chain-id and --network): %w", err)
		}
		contracts, err := eth.NewContracts(rpc, *p.Controller)
		if err != nil {
			return fmt.Errorf("initialize payment contract bindings: %w", err)
		}
		if p.RedeemerMaxFeePerGas != nil {
			contracts.MaxFeePerGas = p.RedeemerMaxFeePerGas.ToBig()
		}
		contracts.CheckRedemptionCost = true
		paymentChain = eth.PaymentChain{Contracts: contracts}
		if p.RedeemerURL == nil {
			if err := paymentChain.CheckRedeemerWallet(parent, wallet); err != nil {
				if errors.Is(err, eth.ErrRedeemerIsOrchestrator) {
					return fmt.Errorf("select a dedicated gas wallet with --keystore-file or --account: %w", err)
				}
				return fmt.Errorf("verify local redemption wallet eligibility (check --rpc-url-file or LIVEPEER_ORCHESTRATOR_RPC_URL, and --controller-address): %w", err)
			}
			redeemerKey, err = eth.OpenKeystore(p.KeystoreFile, p.KeystorePassword, p.KeystorePasswordFile)
			if err != nil {
				return fmt.Errorf("unlock local redemption keystore (check --keystore-file and --keystore-password-file or LIVEPEER_ORCHESTRATOR_KEYSTORE_PASSWORD): %w", err)
			}
			if redeemerKey.Address() != wallet {
				return errors.New("local redemption key does not match the verified keystore address. Check --keystore-file or --account")
			}
		}
		redeemerDB, err = OpenRedeemerDB(p.RedeemerDB)
		if err != nil {
			return fmt.Errorf("open payment database %q (--redeemer-db or LIVEPEER_ORCHESTRATOR_REDEEMER_DB): %w", p.RedeemerDB, err)
		}
		defer redeemerDB.Close()
		observedChain = paymentChain
		if p.ETHUSDFeed != nil {
			rate, until, err := contracts.WeiPerUSD(parent, *p.ETHUSDFeed, p.PriceMaxAge)
			if err != nil {
				registry.metrics.Add("price_feed_updates_total", 1, observability.Labels{"outcome": "error"})
				return fmt.Errorf("read ETH/USD price feed (check --eth-usd-feed, --price-max-age, and LIVEPEER_ORCHESTRATOR_RPC_URL or --rpc-url-file): %w", err)
			}
			registry.setRate(rate, until)
			registry.metrics.Add("price_feed_updates_total", 1, observability.Labels{"outcome": "success"})
		}
		target := "chain"
		if p.RedeemerURL != nil {
			u, e := redemption.RedeemerURL(p.RedeemerURL)
			if e != nil {
				return e
			}
			target = u.String()
		}
		if err := redeemerDB.Bind(parent, redemption.Binding{ChainID: paymentChainID.String(), Controller: *p.Controller, Role: "orchestrator", Destination: target}, redemption.Limits{Pending: p.MaxPendingTickets, PerRecipient: p.MaxTicketsPerRecipient}, paymentChain); err != nil {
			return err
		}
		observedChain.Observer = eth.NewPaymentObserver(paymentChain, p.Network == nodeconfig.Mainnet, recipient)
		engine, err = NewAdaptivePaymentEngine(redeemerDB, observedChain, recipient, p.TicketFaceValue.ToBig(), p.ticketSizing())
		if err != nil {
			return fmt.Errorf("initialize payment engine (check --orchestrator-address and ticket sizing settings): %w", err)
		}
	}
	registry.proxyTemplate = p.ProxyURLTemplate
	logger := slog.New(slog.NewTextHandler(logOut, nil))
	registry.logger = logger.With("component", "orchestrator")
	if err := loadStatic(p.RunnerConfig, registry); err != nil {
		return fmt.Errorf("load static runners from %q (--runner-config or LIVEPEER_ORCHESTRATOR_RUNNER_CONFIG): %w", p.RunnerConfig, err)
	}
	app := NewServer(registry, runnerPolicy, proxyPolicy, logger)
	if p.APIOriginURL.Value != nil {
		app.apiOrigin = p.APIOriginURL.Value
	}
	app.setExcludedHeaders(p.ExcludedHeaders)
	app.excludedCookies = p.ExcludedCookies
	logger = app.logger
	if engine != nil {
		registry.metrics.PaymentObserver(observedChain.Observer, logger)
	}
	defer app.Close()
	app.SetPayment(engine)
	readiness := &paidReadiness{interval: p.HeartbeatInterval}
	if engine != nil {
		registry.metrics.Gauge("redemption_last_success_timestamp_seconds", nil).Set(0)
		registry.metrics.Gauge("redemption_worker_last_completed_timestamp_seconds", nil).Set(0)
		if redeemerKey != nil {
			observedChain.Observer.ObserveRedeemerBalance(redeemerKey.Address(), func(balance *big.Int) {
				registry.metrics.Gauge("redeemer_gas_balance_eth", nil).Set(observability.ETH(new(big.Rat).SetInt(balance)))
			})
		}
		readiness.observer = observedChain.Observer
		redeemerDB.readiness = readiness
	}
	mainListener, err := net.Listen("tcp", p.Listen.String())
	if err != nil {
		return fmt.Errorf("cannot start orchestrator HTTP listener on %s; choose an available address with --listen or LIVEPEER_ORCHESTRATOR_LISTEN: %w", p.Listen, err)
	}
	defer mainListener.Close()
	metricsListener, err := net.Listen("tcp", p.MetricsListen.String())
	if err != nil {
		return fmt.Errorf("cannot start orchestrator metrics listener on %s; choose an available address with --metrics-listen or LIVEPEER_ORCHESTRATOR_METRICS_LISTEN: %w", p.MetricsListen, err)
	}
	defer metricsListener.Close()
	metricsMux := http.NewServeMux()
	metricsMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})
	metricsMux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if engine != nil && !readiness.ready(registry) {
			http.Error(w, "orchestrator payment dependencies unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ready\n")
	})
	metricsMux.Handle("GET /metrics", registry.metrics.Handler())
	ctx, cancel := signal.NotifyContext(parent, syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	if engine != nil {
		var target redemption.Destination
		if p.RedeemerURL != nil {
			policy, e := destination.New("redeemer", p.RedeemerGrants)
			if e != nil {
				return e
			}
			binding, e := redeemerDB.Binding(ctx)
			if e != nil {
				return e
			}
			remote, e := redemption.NewHTTPDestination(p.RedeemerURL, policy, binding, http.Header(p.RedeemerHeaders))
			if e != nil {
				return e
			}
			defer remote.Close()
			target = remote
		} else {
			local, e := redemption.NewChainDestination(eth.WithRPCWork(ctx, "background"), redeemerDB.RedeemerDB, paymentChain, redeemerKey, paymentChainID, redemption.RedemptionOptions{Timeout: p.RedeemerTxTimeout, MaxReplacements: p.RedeemerMaxTxReplacements})
			if e != nil {
				return e
			}
			target = local
		}
		redemptionWorker, err = redemption.NewWorker(redeemerDB.RedeemerDB, paymentChain, target)
		if err != nil {
			return err
		}
	}

	mainServer := &http.Server{BaseContext: func(net.Listener) context.Context { return ctx }, Handler: app, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 1 << 20, MaxHeaderValueCount: 128}
	metricsServer := &http.Server{Handler: metricsMux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 1 << 16, MaxHeaderValueCount: 128}
	errs := make(chan error, 2)
	var workers sync.WaitGroup
	workers.Go(func() { errs <- mainServer.Serve(mainListener) })
	workers.Go(func() { errs <- metricsServer.Serve(metricsListener) })
	logger.Info("orchestrator started", "event", "started", "operation", "serve", "outcome", "success", "listen", p.Listen, "metrics_listen", p.MetricsListen, "onchain", engine != nil)
	// Independent bounded workers keep slow RPC/health calls off the billing
	// and expiry paths. Every worker uses the shutdown context and is joined.
	startWorker := func(period, timeout time.Duration, work func(context.Context)) {
		workers.Go(func() {
			ticker := time.NewTicker(period)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					tickCtx, done := context.WithTimeout(eth.WithRPCWork(ctx, "background"), timeout)
					work(tickCtx)
					done()
				}
			}
		})
	}
	startWorker(p.HeartbeatInterval, time.Second, func(context.Context) { registry.Expire() })
	workers.Go(func() { app.runO2RKeepalives(ctx, 10*time.Second) })
	if engine != nil {
		workers.Go(func() { observedChain.Observer.Run(ctx) })
		startWorker(p.HeartbeatInterval, 30*time.Second, func(ctx context.Context) {
			readiness.check(ctx, redeemerDB, observedChain, engine, registry.metrics, logger)
		})
		if p.ETHUSDFeed != nil {
			startWorker(time.Hour, 30*time.Second, func(ctx context.Context) {
				rate, until, err := paymentChain.Contracts.WeiPerUSD(ctx, *p.ETHUSDFeed, p.PriceMaxAge)
				if err != nil {
					registry.metrics.Add("price_feed_updates_total", 1, observability.Labels{"outcome": "error"})
					logger.Error("price feed unavailable", "event", "price_feed", "operation", "refresh", "outcome", "error", "error_kind", observability.ErrorKind(err))
					return
				}
				registry.setRate(rate, until)
				registry.metrics.Add("price_feed_updates_total", 1, observability.Labels{"outcome": "success"})
			})
		}
		startWorker(time.Second, 5*time.Second, app.ChargePaidSessions)
		startWorker(time.Minute, 5*time.Second, func(ctx context.Context) {
			if err := engine.PruneControlState(ctx); err != nil {
				logger.Error("payment retention", "event", "payment_retention", "operation", "prune", "outcome", "error", "error_kind", observability.ErrorKind(err))
			}
		})
		startWorker(p.HeartbeatInterval, 30*time.Second, func(ctx context.Context) {
			failures := redemptionWorker.Process(ctx)
			for _, err := range failures {
				registry.metrics.Add("redemption_errors_total", 1, observability.Labels{"error_kind": observability.ErrorKind(err)})
				logger.Error("redemption failed", "event", "redemption_pass", "operation", "redeem", "outcome", "error", "error_kind", observability.ErrorKind(err))
			}
			readiness.mu.Lock()
			readiness.workerCompleted = time.Now()
			readiness.mu.Unlock()
			registry.metrics.Gauge("redemption_worker_last_completed_timestamp_seconds", nil).Set(float64(time.Now().Unix()))
			if len(failures) == 0 {
				registry.metrics.Gauge("redemption_last_success_timestamp_seconds", nil).Set(float64(time.Now().Unix()))
			}
		})
	}
	client := healthPolicy.Client()
	client.Timeout = 5 * time.Second
	defer client.CloseIdleConnections()
	if p.RunnerConfig != "" {
		startWorker(p.HeartbeatInterval, 30*time.Second, func(ctx context.Context) { registry.CheckStaticHealth(ctx, client) })
	}
	select {
	case <-ctx.Done():
	case err := <-errs:
		if !errors.Is(err, http.ErrServerClosed) {
			result = err
		}
	}
	cancel()
	app.Close()
	shutdownCtx, done := context.WithTimeout(context.Background(), 15*time.Second)
	defer done()
	if err := mainServer.Shutdown(shutdownCtx); err != nil {
		result = errors.Join(result, err)
		_ = mainServer.Close()
	}
	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		result = errors.Join(result, err)
		_ = metricsServer.Close()
	}
	workers.Wait()
	return result
}
