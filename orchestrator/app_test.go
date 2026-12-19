package orchestrator

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/ethereum/go-ethereum/accounts"
	"github.com/ethereum/go-ethereum/accounts/abi"
	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/holiman/uint256"
	"github.com/j0sh/boa/pkg/boa"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/eth/contracts"
	"github.com/livepeer/node/internal/test"
	"github.com/livepeer/node/nodeconfig"
	"github.com/livepeer/node/pm"
	"github.com/livepeer/node/pm/wire"
	"github.com/stretchr/testify/require"
)

func execute(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var output bytes.Buffer
	cmd := Root(&output, &output)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return output.String(), err
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	return port
}

func startTestOrchestrator(t *testing.T, p Params) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, p, io.Discard) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Error("orchestrator did not stop")
		}
	})
}

func TestAPIOriginURLRouting(t *testing.T) {
	address := fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t))
	metrics := fmt.Sprintf("127.0.0.1:%d", freeTCPPort(t))
	const origin = "orchestrator.internal"
	t.Setenv("LIVEPEER_ORCHESTRATOR_BOOTSTRAP_SECRET", "bootstrap")
	t.Setenv("LIVEPEER_ORCHESTRATOR_API_ORIGIN_URL", "http://wrong.internal:8935")
	cmd := Root(io.Discard, io.Discard)
	cmd.SetArgs([]string{"--config", "", "--listen", address, "--metrics-listen", metrics,
		"--service-url", "https://public.example",
		"--api-origin-url", "http://" + origin + ":80"})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- cmd.ExecuteContext(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("orchestrator did not stop")
		}
	})
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	request := func(host string) int {
		req, err := http.NewRequest(http.MethodGet, "http://"+address+"/discovery", nil)
		require.NoError(t, err)
		req.Host = host
		response, err := client.Do(req)
		if err != nil {
			return 0
		}
		defer response.Body.Close()
		return response.StatusCode
	}
	require.Eventually(t, func() bool { return request(origin) == http.StatusOK }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, http.StatusOK, request(origin+":80"))
	for _, host := range []string{origin + ":443", "public.example", "wrong.internal:8935", "other.example"} {
		require.Equal(t, http.StatusNotFound, request(host), host)
	}
}

func TestOnchainHTTPStartup(t *testing.T) {
	for _, tc := range []struct {
		name        string
		remote      bool
		queueWinner bool
	}{
		{name: "local estimate failure", queueWinner: true},
		{name: "remote empty queue", remote: true},
		{name: "remote delivery failure", remote: true, queueWinner: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
			mainPort, metricsPort := freeTCPPort(t), freeTCPPort(t)
			address := fmt.Sprintf("http://127.0.0.1:%d", mainPort)
			p := paymentKeystoreParams(t, "http://127.0.0.1:1")
			p.HeartbeatInterval = time.Second
			p.TicketFaceValue, p.TicketWinProb = uint256.NewInt(100), nil
			var wallet ethcommon.Address
			if tc.remote {
				p.RedeemerURL = mustURL(t, "http://127.0.0.1:1")
				p.RedeemerGrants = []string{"127.0.0.1"}
			} else {
				p.KeystoreFile, p.KeystorePasswordFile = test.WriteFixedKeystore(t)
				_, address, err := eth.SelectKeystore(p.KeystoreDir(), p.KeystoreFile, nil)
				require.NoError(t, err)
				wallet = address
			}
			recipient := *p.OrchestratorAddress
			var walletChecked atomic.Bool
			walletChecked.Store(tc.remote)
			dependencies := make(chan struct{})
			releaseDependencies := sync.OnceFunc(func() { close(dependencies) })
			rpc := test.NewChainRPC(t)
			rpc.Update(func(s *test.ChainState) {
				s.ChainID, s.Round, s.CurrentRound = 1, 1, 1
				s.Recipient, s.Fail = recipient, "eth_estimateGas"
				s.RedemptionWallet = wallet
				s.Before = func(ctx context.Context, method string) {
					if !walletChecked.Load() {
						walletChecked.Store(method == "BondingManager.isActiveTranscoder")
						return
					}
					if method == "eth_chainId" {
						return
					}
					select {
					case <-dependencies:
					case <-ctx.Done():
					}
				}
			})
			defer releaseDependencies()
			p.RPCURL, p.Controller = mustURL(t, rpc.URL), &rpc.Controller
			require.NoError(t, p.Listen.UnmarshalText(fmt.Appendf(nil, "unsafe@0.0.0.0:%d", mainPort)))
			require.NoError(t, p.MetricsListen.UnmarshalText(fmt.Appendf(nil, "unsafe@0.0.0.0:%d", metricsPort)))
			metricsURL := fmt.Sprintf("http://127.0.0.1:%d", metricsPort)
			p.ServiceURL = boa.Text[*url.URL]{Value: mustURL(t, "https://public.example/external")}
			p.APIOriginURL = boa.Text[*url.URL]{Value: mustURL(t, address)}
			p.RunnerConfig = filepath.Join(t.TempDir(), "runners.toml")
			require.NoError(t, os.WriteFile(p.RunnerConfig, []byte("[[Runners]]\nID = 'r'\nRunnerURL = 'https://runner.example'\nApp = 'test'\n[Runners.PriceInfo]\nPrice = 1\n"), 0600))
			startTestOrchestrator(t, p)
			require.Eventually(t, func() bool {
				response, err := client.Get(address + "/external/discovery")
				if err != nil {
					return false
				}
				defer response.Body.Close()
				return response.StatusCode == http.StatusOK
			}, 5*time.Second, 20*time.Millisecond)
			if tc.remote {
				require.Zero(t, rpc.Stats().Calls["BondingManager.isRegisteredTranscoder"])
			} else {
				require.EqualValues(t, 1, rpc.Stats().Calls["BondingManager.isRegisteredTranscoder"])
			}
			require.FileExists(t, p.RedeemerDB)
			response, err := client.Get(metricsURL + "/readyz")
			require.NoError(t, err)
			response.Body.Close()
			require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
			if tc.queueWinner {
				store, err := OpenRedeemerDB(p.RedeemerDB)
				require.NoError(t, err)
				defer store.Close()
				require.NoError(t, store.StoreWinningTicket(&pm.SignedTicket{Ticket: &pm.Ticket{PayerAddress: recipient, Recipient: recipient, FaceValue: big.NewInt(1000), WinProb: big.NewInt(100), TicketNonce: 1, RecipientRandHash: crypto.Keccak256Hash([]byte("failed ticket")), CreationRound: 1, CreationRoundBlockHash: rpc.State().RoundHash, ParamsExpirationBlock: big.NewInt(0)}, Sig: make([]byte, 65), RecipientRand: big.NewInt(1)}))
			}
			response, err = client.Get(address + "/external/discovery")
			require.NoError(t, err)
			defer response.Body.Close()
			var entries []discoveryEntry
			require.NoError(t, json.NewDecoder(response.Body).Decode(&entries))
			require.Len(t, entries, 1)
			require.Equal(t, p.ServiceURL.String(), entries[0].Address)
			require.Equal(t, recipient.Hex(), entries[0].Orchestrator)
			releaseDependencies()
			payer := paymentTestKey(t)
			request, err := http.NewRequest(http.MethodPost, address+"/external/apps/r/session", nil)
			require.NoError(t, err)
			request.Header.Set("Livepeer-Payer-Address", payer.Address().Hex())
			require.Eventually(t, func() bool {
				response, err = client.Do(request)
				if err != nil {
					return false
				}
				if response.StatusCode == http.StatusPaymentRequired {
					return true
				}
				response.Body.Close()
				return false
			}, 3*time.Second, 10*time.Millisecond)
			defer response.Body.Close()
			require.Equal(t, http.StatusPaymentRequired, response.StatusCode)
			var challenge Challenge
			require.NoError(t, json.NewDecoder(response.Body).Decode(&challenge))
			encoded, err := base64.StdEncoding.DecodeString(challenge.PaymentParams)
			require.NoError(t, err)
			info, err := wire.DecodeOrchestratorInfo(encoded)
			require.NoError(t, err)
			require.Equal(t, recipient.Bytes(), info.Address)
			require.Equal(t, recipient.Bytes(), info.TicketParams.Recipient)
			require.Equal(t, uint64(100), new(big.Int).SetBytes(info.TicketParams.FaceValue).Uint64())
			require.Equal(t, uint64(3), new(big.Int).Quo(new(big.Int).Mul(new(big.Int).SetBytes(info.TicketParams.WinProb), big.NewInt(100)), maxWinProb).Uint64())
			require.Eventually(t, func() bool {
				ready, err := client.Get(metricsURL + "/readyz")
				if err != nil {
					return false
				}
				defer ready.Body.Close()
				return ready.StatusCode == http.StatusOK
			}, 7*time.Second, 20*time.Millisecond, "on-chain readiness must become healthy after the first dependency and worker observations")
			response, err = client.Get(metricsURL + "/metrics")
			require.NoError(t, err)
			metrics, err := io.ReadAll(response.Body)
			response.Body.Close()
			require.NoError(t, err)
			require.Equal(t, tc.queueWinner, strings.Contains(string(metrics), "livepeer_redemption_errors_total{"), "readiness must include completion of the first worker pass, including ticket failure")
			require.Equal(t, tc.queueWinner && !tc.remote, rpc.Stats().Calls["eth_estimateGas"] > 0, "only local redemption estimates transaction gas")

		})
	}
}

func TestLocalOrchestratorRedemption(t *testing.T) {
	const gasCost = 21000 * 203 // The fixture estimates 21000 gas at a fee cap of 203.
	for _, tc := range []struct {
		name      string
		faceValue int64
		submit    bool
	}{
		{"payout equals gas cost", gasCost, false},
		{"payout exceeds gas cost", gasCost + 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := test.NewRedemptionRPC(t)
			p := paymentKeystoreParams(t, f.Server.URL)
			p.KeystoreFile, p.KeystorePasswordFile = test.WriteFixedKeystore(t)
			_, wallet, err := eth.SelectKeystore(p.KeystoreDir(), p.KeystoreFile, nil)
			require.NoError(t, err)
			f.Mu.Lock()
			f.Wallet = wallet
			f.Mu.Unlock()
			p.HeartbeatInterval = 20 * time.Millisecond
			port := freeTCPPort(t)
			require.NoError(t, p.MetricsListen.UnmarshalText(fmt.Appendf(nil, "127.0.0.1:%d", port)))
			payer, err := crypto.GenerateKey()
			require.NoError(t, err)
			ticket := &pm.SignedTicket{Ticket: &pm.Ticket{
				PayerAddress:           crypto.PubkeyToAddress(payer.PublicKey),
				Recipient:              *p.OrchestratorAddress,
				FaceValue:              big.NewInt(tc.faceValue),
				WinProb:                new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1)),
				TicketNonce:            1,
				RecipientRandHash:      crypto.Keccak256Hash(ethcommon.LeftPadBytes([]byte{1}, 32)),
				CreationRound:          1,
				CreationRoundBlockHash: ethcommon.HexToHash("0x1"),
				ParamsExpirationBlock:  big.NewInt(10),
			}, RecipientRand: big.NewInt(1)}
			ticket.Sig, err = crypto.Sign(accounts.TextHash(ticket.Hash().Bytes()), payer)
			require.NoError(t, err)
			ticket.Sig[64] += 27
			store, err := OpenRedeemerDB(p.RedeemerDB)
			require.NoError(t, err)
			require.NoError(t, store.StoreWinningTicket(ticket))
			require.NoError(t, store.Close())
			startTestOrchestrator(t, p)
			client := &http.Client{Timeout: time.Second}
			require.Eventually(t, func() bool {
				response, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
				if err != nil {
					return false
				}
				defer response.Body.Close()
				body, err := io.ReadAll(response.Body)
				if err != nil {
					return false
				}
				for _, line := range strings.Split(string(body), "\n") {
					if strings.HasPrefix(line, "livepeer_redemption_worker_last_completed_timestamp_seconds{") {
						fields := strings.Fields(line)
						n, _ := strconv.ParseFloat(fields[len(fields)-1], 64)
						return n > 0
					}
				}
				return false
			}, 3*time.Second, 10*time.Millisecond)
			f.Mu.Lock()
			estimates := f.GasEstimates
			f.Mu.Unlock()
			require.Positive(t, estimates, "the queued winner reached the actual local transaction plan")
			sent := f.Transactions()
			if !tc.submit {
				require.Empty(t, sent, "equality must withhold the transaction")
				return
			}
			require.Len(t, sent, 1)
			sender, err := types.Sender(types.LatestSignerForChainID(big.NewInt(1)), sent[0])
			require.NoError(t, err)
			require.Equal(t, wallet, sender)
			broker, err := contracts.TicketBrokerMetaData.GetAbi()
			require.NoError(t, err)
			data := sent[0].Data()
			require.GreaterOrEqual(t, len(data), 4)
			method := broker.Methods["redeemWinningTicket"]
			require.Equal(t, method.ID, data[:4])
			args, err := method.Inputs.Unpack(data[4:])
			require.NoError(t, err)
			redeemed := abi.ConvertType(args[0], new(contracts.MTicketBrokerCoreTicket)).(*contracts.MTicketBrokerCoreTicket)
			require.Equal(t, *p.OrchestratorAddress, redeemed.Recipient)
		})
	}
}

func TestExcludedHeadersEnvironmentAndFlag(t *testing.T) {
	t.Setenv("LIVEPEER_ORCHESTRATOR_EXCLUDED_HEADERS", "CF-Access-*,Cookie")
	for _, args := range [][]string{nil, {"--excluded-headers", "X-Ingress-Token"}} {
		output, err := execute(t, append([]string{"--config", "", "--print-config"}, args...)...)
		require.NoError(t, err)
		var printed Params
		require.NoError(t, toml.Unmarshal([]byte(output), &printed))
		want := []string{"CF-Access-*", "Cookie"}
		if len(args) > 0 {
			want = []string{"X-Ingress-Token"}
		}
		require.Equal(t, want, printed.ExcludedHeaders)
	}
}

func TestExcludedCookiesEnvironmentAndFlag(t *testing.T) {
	t.Setenv("LIVEPEER_ORCHESTRATOR_EXCLUDED_COOKIES", "CF_Authorization")
	for _, args := range [][]string{nil, {"--excluded-cookies", "ingress_session"}} {
		output, err := execute(t, append([]string{"--config", "", "--print-config"}, args...)...)
		require.NoError(t, err)
		var printed Params
		require.NoError(t, toml.Unmarshal([]byte(output), &printed))
		want := []string{"CF_Authorization"}
		if len(args) > 0 {
			want = []string{"ingress_session"}
		}
		require.Equal(t, want, printed.ExcludedCookies)
	}
	require.NoError(t, validateExcludedCookies([]string{"CF_Authorization", "session-v1"}))
	for _, name := range []string{"", "bad name", "name=value", "name;other", "name\r\n", "é"} {
		require.ErrorContains(t, validateExcludedCookies([]string{name}), "--excluded-cookies")
	}
}

func TestExcludedHeadersValidation(t *testing.T) {
	require.NoError(t, validateExcludedHeaders(nil))
	require.NoError(t, validateExcludedHeaders([]string{"CF-Access-*", "Cookie", "X-Exact", "X_Valid!#$%&'+-.^`|~"}))
	t.Setenv("LIVEPEER_ORCHESTRATOR_BOOTSTRAP_SECRET", "test")
	for _, pattern := range []string{
		"", "*", "CF-*-Access", "CF-Access-**", "Bad Header", "Header: value", "Header\r\n", "Héader",
	} {
		t.Run(fmt.Sprintf("%q", pattern), func(t *testing.T) {
			require.ErrorContains(t, validateExcludedHeaders([]string{pattern}), "--excluded-headers")
			// CLI list parsing treats empty input as clearing the list and trims whitespace.
			if pattern == "" || strings.TrimSpace(pattern) != pattern {
				return
			}
			_, err := execute(t, "--config", "", "--excluded-headers", pattern)
			require.ErrorContains(t, err, "--excluded-headers")
			require.True(t, boa.IsUserInputError(err))
		})
	}
}

func TestConfigPrecedenceAndRedaction(t *testing.T) {
	for _, ext := range []string{".toml", ".json"} {
		t.Run(ext, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config"+ext)
			t.Setenv("LIVEPEER_ORCHESTRATOR_KEYSTORE_PASSWORD", "keystore-secret")
			config := []byte(`ServiceURL = 'https://file.example'
Listen = '127.0.0.1:8000'
RedeemerMaxFeePerGas = '100'
ChainID = 1
Controller = '0x0000000000000000000000000000000000000001'
OrchestratorAddress = '0x0000000000000000000000000000000000000011'
WeiPerUSD = '1/2'
KeystoreFile = '/missing/account.json'
RunnerGrants = ['10.0.0.0/8', 'fc00::/7']
ExcludedHeaders = ['CF-Access-*', 'Cookie']
`)
			test.WriteConfig(t, path, string(config))
			for key, value := range map[string]string{
				"SERVICE_URL": "https://env.example", "BOOTSTRAP_SECRET": "super-secret-env", "LISTEN": "127.0.0.1:8001",
				"REDEEMER_MAX_FEE_PER_GAS": "200", "CHAIN_ID": "2",
				"CONTROLLER_ADDRESS": "0x0000000000000000000000000000000000000002", "WEI_PER_USD": "2/3",
				"SESSION_PROXY_GRANTS": "10.0.0.0/8,fc00::/7",
			} {
				t.Setenv("LIVEPEER_ORCHESTRATOR_"+key, value)
			}
			output, err := execute(t, "--config", path, "--listen", "unsafe@0.0.0.0:8002",
				"--service-url", "https://user:password@flag.example", "--redeemer-max-fee-per-gas", "300",
				"--chain-id", "3", "--controller-address", "0x0000000000000000000000000000000000000003",
				"--health-grants", "10.0.0.0/8,fc00::/7", "--print-config")
			require.NoError(t, err)
			require.Contains(t, output, "unsafe@0.0.0.0:8002")
			for _, absent := range []string{"127.0.0.1:8001", "127.0.0.1:8000", "password", "keystore", "/missing/", "flag.example", "env.example", "super-secret-env", "keystore-secret", path} {
				require.NotContains(t, output, absent)
			}
			require.Contains(t, output, `RedeemerMaxFeePerGas = "300"`)
			var printed map[string]any
			require.NoError(t, toml.Unmarshal([]byte(output), &printed))
			for _, key := range []string{"RunnerGrants", "SessionProxyGrants", "HealthGrants"} {
				require.Equal(t, []any{"10.0.0.0/8", "fc00::/7"}, printed[key], key)
			}
			require.EqualValues(t, 3, printed["ChainID"])
			require.Equal(t, "0x0000000000000000000000000000000000000003", printed["Controller"])
			require.Equal(t, "0x0000000000000000000000000000000000000011", printed["OrchestratorAddress"])
			require.Equal(t, "2/3", printed["WeiPerUSD"])
			require.Equal(t, "5s", printed["HeartbeatInterval"])
			require.Equal(t, []any{"CF-Access-*", "Cookie"}, printed["ExcludedHeaders"])
			for _, key := range []string{"ServiceURL", "RPCURL", "BootstrapSecret", "KeystoreFile", "KeystorePassword", "KeystorePasswordFile", "RunnerConfig", "TicketFaceValue"} {
				require.NotContains(t, printed, key)
			}
		})
	}
}

func TestLocalExampleConfig(t *testing.T) {
	_, err := execute(t, "--config", "../configs/orchestrator/local.example.toml", "--print-config")
	require.NoError(t, err)
}

func TestLifecycleTimeoutConfig(t *testing.T) {
	t.Setenv("LIVEPEER_ORCHESTRATOR_BOOTSTRAP_SECRET", "test")
	path := filepath.Join(t.TempDir(), "config.toml")
	test.WriteConfig(t, path, "DrainTimeout = \"2h\"\nSessionIdleTimeout = \"2m\"")
	for _, tc := range []struct {
		name, drainEnv, idleEnv string
		wantDrain, wantIdle     string
		args                    []string
	}{
		{name: "default", wantDrain: "12h0m0s", wantIdle: "30s", args: []string{"--config", ""}},
		{name: "file", wantDrain: "2h0m0s", wantIdle: "2m0s", args: []string{"--config", path}},
		{name: "environment", drainEnv: "1h", idleEnv: "1m", wantDrain: "1h0m0s", wantIdle: "1m0s", args: []string{"--config", path}},
		{name: "flag", drainEnv: "1h", idleEnv: "1m", wantDrain: "30m0s", wantIdle: "10s",
			args: []string{"--config", path, "--drain-timeout", "30m", "--session-idle-timeout", "10s"}},
		{name: "zero", drainEnv: "1h", idleEnv: "1m", wantDrain: "0s", wantIdle: "0s",
			args: []string{"--config", path, "--drain-timeout", "0", "--session-idle-timeout", "0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("LIVEPEER_ORCHESTRATOR_DRAIN_TIMEOUT", tc.drainEnv)
			t.Setenv("LIVEPEER_ORCHESTRATOR_SESSION_IDLE_TIMEOUT", tc.idleEnv)
			output, err := execute(t, append(tc.args, "--print-config")...)
			require.NoError(t, err)
			var printed map[string]any
			require.NoError(t, toml.Unmarshal([]byte(output), &printed))
			require.Equal(t, tc.wantDrain, printed["DrainTimeout"])
			require.Equal(t, tc.wantIdle, printed["SessionIdleTimeout"])
		})
	}
	idleArgs := []string{"--config", "", "--session-idle-timeout", "-1ns"}
	for _, args := range [][]string{idleArgs, append(idleArgs, "--print-config")} {
		_, err := execute(t, args...)
		require.ErrorContains(t, err, "--session-idle-timeout must be nonnegative")
		require.True(t, boa.IsUserInputError(err))
	}
	for _, value := range []string{"-1ns", "12h1ns"} {
		_, err := execute(t, "--config", "", "--drain-timeout", value)
		require.ErrorContains(t, err, "--drain-timeout must be between 0 and 12h")
		require.True(t, boa.IsUserInputError(err))
	}
	// Validate valid boundaries without starting listeners or other resources.
	p := Params{
		BootstrapSecret: "test", HeartbeatInterval: time.Second, HeartbeatTTL: time.Minute,
		Listen:        boa.HTTPBind{AddrPort: netip.MustParseAddrPort("127.0.0.1:0")},
		MetricsListen: boa.HTTPBind{AddrPort: netip.MustParseAddrPort("127.0.0.1:0")},
		ServiceURL:    boa.Text[*url.URL]{Value: mustURL(t, "http://127.0.0.1:8935")},
	}
	for _, timeout := range []time.Duration{0, 12 * time.Hour} {
		p.DrainTimeout = timeout
		require.NoError(t, p.Validate())
	}
}

func TestConfigErrorRemedies(t *testing.T) {
	for _, tc := range []struct {
		name, network, home, config, remedy string
	}{
		{name: "discovery network mismatch", home: t.TempDir(), config: "Network = 'arbitrum-one-mainnet'", remedy: "pass --network arbitrum-one-mainnet or select the file with --config"},
		{name: "missing HOME", network: "offchain", remedy: "set HOME or pass --data-dir"},
		{name: "invalid network", network: "..", home: t.TempDir(), remedy: "set --network to a name such as arbitrum-one-mainnet or offchain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", tc.home)
			args := []string{"--print-config"}
			if tc.network != "" {
				args = append(args, "--network", tc.network)
			}
			if tc.config != "" {
				dir := t.TempDir()
				require.NoError(t, os.WriteFile(filepath.Join(dir, "config.toml"), []byte(tc.config), 0600))
				args = append(args, "--data-dir", dir)
			}
			_, err := execute(t, args...)
			require.ErrorContains(t, err, tc.remedy)
			require.True(t, boa.IsUserInputError(err))
			require.NotContains(t, err.Error(), "FuncCtx")
		})
	}
}

func TestConfigRejectsUnknownAndDirectSecrets(t *testing.T) {
	for _, content := range []string{
		"unknown_key = 1\n",
		"BootstrapSecret = 'forbidden'\n",
		"RPCURL = 'https://forbidden.example'\n",
		"KeystorePassword = 'forbidden'\n",
		"payment_chain_id = 1\n",
		"PrintConfig = true\n",
	} {
		path := filepath.Join(t.TempDir(), "config.toml")
		require.NoError(t, os.WriteFile(path, []byte(content), 0600))
		_, err := execute(t, "--config", path, "--print-config")
		require.Error(t, err, content)
	}
	_, err := execute(t, "--bootstrap-secret", "literal", "--print-config")
	require.Error(t, err)
	t.Setenv("LIVEPEER_ORCHESTRATOR_PRINT_CONFIG", "true")
	_, err = execute(t)
	require.ErrorContains(t, err, "bootstrap secret or static runner config")
}

func TestSecretEnvironmentFileConflict(t *testing.T) {
	secretFile := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(secretFile, []byte("file-secret\n"), 0600))
	t.Setenv("LIVEPEER_ORCHESTRATOR_BOOTSTRAP_SECRET", "env-secret")
	_, err := execute(t, "--bootstrap-secret-file", secretFile, "--print-config")
	require.ErrorContains(t, err, "cannot both be set")
}

func TestSecretFilesPreserveBytesAndRedactErrors(t *testing.T) {
	t.Chdir(t.TempDir())
	secretFile := "secret"
	require.NoError(t, os.WriteFile(secretFile, []byte("exact-secret\n"), 0600))
	var p Params
	require.NoError(t, (boa.Cmd[Params]{Params: &p, RawArgs: []string{"--bootstrap-secret-file", secretFile}}).Validate())
	require.Equal(t, "exact-secret\n", p.BootstrapSecret)
	// A file-only payment setting must select the same defaults as its value.
	require.NoError(t, os.WriteFile(secretFile, []byte("https://rpc.example"), 0600))
	args := []string{"--config=", "--network", "arbitrum-one-mainnet", "--data-dir", t.TempDir(), "--print-config"}
	fileConfig, err := execute(t, append(args, "--rpc-url-file", secretFile)...)
	require.NoError(t, err)
	t.Setenv("LIVEPEER_ORCHESTRATOR_RPC_URL", "https://rpc.example")
	valueConfig, err := execute(t, args...)
	require.NoError(t, err)
	require.Equal(t, valueConfig, fileConfig)
	require.Contains(t, fileConfig, "ChainID = 42161")
	require.Contains(t, fileConfig, "payments.sqlite")
	t.Setenv("LIVEPEER_ORCHESTRATOR_RPC_URL", "")
	secret := "https://user:private-password@rpc.example/\n"
	require.NoError(t, os.WriteFile(secretFile, []byte(secret), 0600))
	_, err = execute(t, "--rpc-url-file", secretFile, "--print-config")
	require.Error(t, err)
	require.NotContains(t, err.Error(), "private-password")
	require.NotContains(t, err.Error(), "rpc.example")
}

func TestValidationBeforeStartup(t *testing.T) {
	t.Setenv("LIVEPEER_ORCHESTRATOR_BOOTSTRAP_SECRET", "test")
	for _, value := range []string{"/relative", "ftp://api.example", "http://user:pass@api.example", "http://api.example/path", "http://api.example?", "http://api.example?x=1", "http://api.example#fragment"} {
		_, err := execute(t, "--config", "", "--api-origin-url", value)
		require.ErrorContains(t, err, "api-origin-url", value)
		require.True(t, boa.IsUserInputError(err))
	}
	for _, flag := range []string{"--runner-grants", "--session-proxy-grants", "--health-grants"} {
		_, err := execute(t, "--config", "", flag, "10.0.0.0/33")
		require.ErrorContains(t, err, flag+" destination grant")
		require.True(t, boa.IsUserInputError(err))
	}
	db := filepath.Join(t.TempDir(), "payments.sqlite")
	_, err := execute(t, "--redeemer-db", db)
	require.ErrorContains(t, err, "on-chain ticket redemption requires an explicit --network")
	require.True(t, boa.IsUserInputError(err))
	require.NoFileExists(t, db)
	for _, tc := range []struct{ value, want string }{{"", "IP:port"}, {"0.0.0.0:8936", "unsafe@0.0.0.0:8936"}} {
		for _, flag := range []string{"--listen", "--metrics-listen"} {
			_, err = execute(t, flag, tc.value)
			require.ErrorContains(t, err, tc.want)
			require.True(t, boa.IsUserInputError(err))
		}
	}

	_, err = execute(t, "--orchestrator-address", "0x0000000000000000000000000000000000000001")
	require.ErrorContains(t, err, "on-chain ticket redemption requires an explicit --network")
	_, err = execute(t, "--network", "test", "--orchestrator-address", "0x0000000000000000000000000000000000000000")
	require.ErrorContains(t, err, "requires --orchestrator-address")
	p := paymentKeystoreParams(t, "http://127.0.0.1:1")
	p.KeystoreFile, p.KeystorePasswordFile = "/missing/key", "/missing/password"
	p.TicketWinProb = new(uint256.Int).SetAllOne()
	require.ErrorContains(t, Serve(t.Context(), p, io.Discard), "ticket-win-prob must be less than")
}

func TestStaticRunnerTOML(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runners.toml")
	const schemaURL = "https://docs.example/openapi.json"
	config := `[[Runners]]
ID = "r"
RunnerURL = "https://runner.example/base"
OpenAPIURL = "` + schemaURL + `"
App = "test"
HealthCode = 204
[Runners.GPU]
ID = "0"
Name = "H100"
VRAMMB = 80000
[Runners.PriceInfo]
Price = 1.5
Currency = "usd"
Unit = "fixed"
`
	require.NoError(t, os.WriteFile(path, []byte(config), 0600))
	registry := NewRegistry("", "https://public.example", time.Second, time.Minute)
	registry.SetWeiPerUSD(big.NewRat(1, 1))
	require.NoError(t, loadStatic(path, registry))
	runner := registry.apps["r"]
	require.Equal(t, 204, runner.HealthCode)
	require.Equal(t, schemaURL, registry.Discovery()[0].Runners[0].OpenAPIURL)
	require.Equal(t, "1.5", runner.USDQuote.Price.String())
	require.Equal(t, &runnerGPU{ID: "0", Name: "H100", VRAMMB: 80000}, runner.GPU)
	require.NoError(t, os.WriteFile(path, []byte(strings.Replace(config, schemaURL, "/openapi.json", 1)), 0600))
	require.ErrorContains(t, loadStatic(path, registry), "openapi_url must be an absolute HTTP or HTTPS URL")
	for _, price := range []string{"", "Price = 0\n", "Price = 0.0\n"} {
		require.NoError(t, os.WriteFile(path, []byte(strings.Replace(config, "Price = 1.5\n", price, 1)), 0600))
		require.ErrorContains(t, loadStatic(path, registry), "positive")
	}
	require.NoError(t, os.WriteFile(path, []byte(config+"PriceUSD = 2\n"), 0600))
	require.ErrorContains(t, loadStatic(path, registry), "unknown static runner keys")
}

func TestRedemptionValidationBeforeResources(t *testing.T) {
	path := filepath.Join(t.TempDir(), "payments.sqlite")
	require.NoError(t, os.WriteFile(path, nil, 0600))
	t.Setenv("LIVEPEER_ORCHESTRATOR_REDEEMER_DB", path)
	t.Setenv("LIVEPEER_ORCHESTRATOR_RPC_URL", "http://127.0.0.1:1")
	t.Setenv("LIVEPEER_ORCHESTRATOR_CHAIN_ID", "1")
	t.Setenv("LIVEPEER_ORCHESTRATOR_SUBMIT", "true")
	hash := ethcommon.Hash{31: 1}.Hex()
	_, err := execute(t, "redemptions", "--retry-transaction", hash)
	require.ErrorContains(t, err, "retry requires --submit")
	require.True(t, boa.IsUserInputError(err))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Empty(t, data, "validation must precede SQLite initialization")
	output, err := execute(t, "redemptions")
	require.NoError(t, err, "environment variables configure inspection, but cannot authorize submission")
	require.JSONEq(t, "[]", output)
}

func paymentKeystoreParams(t *testing.T, endpoint string) Params {
	t.Helper()
	return Params{
		Settings:          nodeconfig.Settings{Network: "test"},
		RedeemerTxTimeout: 5 * time.Minute, RedeemerMaxTxReplacements: 1,

		Listen: boa.HTTPBind{AddrPort: netip.MustParseAddrPort("127.0.0.1:0")}, MetricsListen: boa.HTTPBind{AddrPort: netip.MustParseAddrPort("127.0.0.1:0")}, ServiceURL: boa.Text[*url.URL]{Value: mustURL(t, "http://127.0.0.1:8935")},
		BootstrapSecret: "test", HeartbeatInterval: time.Hour, HeartbeatTTL: 2 * time.Hour,
		RedeemerDB: filepath.Join(t.TempDir(), "payments.sqlite"), RPCURL: mustURL(t, endpoint),
		OrchestratorAddress: new(ethcommon.HexToAddress("0x5678")),
		ChainID:             new(uint64(1)), Controller: new(ethcommon.HexToAddress("0x0000000000000000000000000000000000001000")),
		WeiPerUSD: big.NewRat(1, 1), TicketFaceValue: uint256.NewInt(1), TicketWinProb: uint256.NewInt(1),
	}
}

func TestOnchainRedemptionRequiresRecipient(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recipient *ethcommon.Address
	}{
		{name: "missing"},
		{name: "zero", recipient: new(ethcommon.Address)},
	} {
		for _, mode := range []string{"local", "remote"} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				p := paymentKeystoreParams(t, "http://127.0.0.1:1")
				p.OrchestratorAddress = tc.recipient
				if mode == "remote" {
					p.RedeemerURL = mustURL(t, "http://127.0.0.1:1")
				}
				require.ErrorContains(t, Serve(t.Context(), p, io.Discard), "requires --orchestrator-address")
				require.NoFileExists(t, p.RedeemerDB)
			})
		}
	}
}

func TestLocalRedemptionWalletRejectedBeforeStartup(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		sameWallet, accountMismatch bool
		registered, active          bool
		activeError, snapshotError  bool
		wantError                   string
	}{
		{name: "same wallet", sameWallet: true, wantError: "keystore matches --orchestrator-address"},
		{name: "account mismatch", accountMismatch: true, wantError: "--account does not match"},
		{name: "registered", registered: true, wantError: "select a dedicated gas wallet"},
		{name: "active", active: true, wantError: "select a dedicated gas wallet"},
		{name: "active lookup unavailable", activeError: true, wantError: "verify local redemption wallet eligibility"},
		{name: "snapshot unavailable", snapshotError: true, wantError: "verify local redemption wallet eligibility"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := test.NewRedemptionRPC(t)
			p := paymentKeystoreParams(t, f.Server.URL)
			p.KeystoreFile, _ = test.WriteFixedKeystore(t)
			p.KeystorePassword = new("wrong password must not be used")
			_, wallet, err := eth.SelectKeystore(p.KeystoreDir(), p.KeystoreFile, nil)
			require.NoError(t, err)
			if tc.sameWallet {
				p.OrchestratorAddress = &wallet
			}
			if tc.accountMismatch {
				p.Account = new(ethcommon.HexToAddress("0x9000"))
			}
			f.Mu.Lock()
			f.Wallet, f.Registered, f.WalletActive = wallet, tc.registered, tc.active
			f.ActiveError, f.SnapshotError = tc.activeError, tc.snapshotError
			f.Mu.Unlock()
			err = Serve(t.Context(), p, io.Discard)
			require.ErrorContains(t, err, tc.wantError)
			require.NotContains(t, err.Error(), "cannot decrypt")
			require.NoFileExists(t, p.RedeemerDB)
			f.Mu.Lock()
			defer f.Mu.Unlock()
			if tc.registered || tc.active || tc.activeError {
				require.Equal(t, wallet, f.RegisteredAccount)
				require.Equal(t, wallet, f.ActiveRecipient)
			} else {
				require.Zero(t, f.ContractCalls)
			}
		})
	}
}

func TestLocalRedemptionKeyMustMatchVerifiedWallet(t *testing.T) {
	f := test.NewRedemptionRPC(t)
	p := paymentKeystoreParams(t, f.Server.URL)
	p.KeystoreFile, p.KeystorePasswordFile = test.WriteFixedKeystore(t)
	var keystore map[string]json.RawMessage
	data, err := os.ReadFile(p.KeystoreFile)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &keystore))
	wallet := ethcommon.HexToAddress("0x9000")
	keystore["address"], err = json.Marshal(wallet)
	require.NoError(t, err)
	data, err = json.Marshal(keystore)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(p.KeystoreFile, data, 0600))
	f.Mu.Lock()
	f.Wallet = wallet
	f.Mu.Unlock()
	require.ErrorContains(t, Serve(t.Context(), p, io.Discard), "does not match the verified keystore address")
	require.NoFileExists(t, p.RedeemerDB)
	f.Mu.Lock()
	defer f.Mu.Unlock()
	require.Equal(t, wallet, f.RegisteredAccount)
}

func TestPaymentKeystoreFailuresBeforeStartup(t *testing.T) {
	t.Setenv("LIVEPEER_ORCHESTRATOR_NETWORK", "test")
	path, passwordPath := test.WriteKeystore(t, nil)
	require.NoError(t, os.WriteFile(passwordPath, []byte("wrong-secret"), 0600))
	f := test.NewRedemptionRPC(t)
	_, wallet, err := eth.SelectKeystore("", path, nil)
	require.NoError(t, err)
	f.Mu.Lock()
	f.Wallet = wallet
	f.Mu.Unlock()
	t.Setenv("LIVEPEER_ORCHESTRATOR_BOOTSTRAP_SECRET", "test")
	t.Setenv("LIVEPEER_ORCHESTRATOR_RPC_URL", f.Server.URL)
	for source, name := range []string{"config", "env", "cli"} {
		t.Run(name, func(t *testing.T) {
			p := paymentKeystoreParams(t, f.Server.URL)
			paths := [3][2]string{{"/missing/key", "/missing/password"}, {"/missing/key", "/missing/password"}, {"/missing/key", "/missing/password"}}
			paths[source] = [2]string{path, passwordPath}
			config := filepath.Join(t.TempDir(), "orchestrator.toml")
			require.NoError(t, os.WriteFile(config, []byte(fmt.Sprintf("KeystoreFile = %q\nKeystorePasswordFile = %q\n", paths[0][0], paths[0][1])), 0600))
			args := []string{"--config", config, "--redeemer-db", p.RedeemerDB, "--chain-id", strconv.FormatUint(*p.ChainID, 10),
				"--controller-address", p.Controller.Hex(), "--orchestrator-address", p.OrchestratorAddress.Hex(),
				"--wei-per-usd", "1", "--ticket-face-value", "1", "--ticket-win-prob", "1"}
			if source > 0 {
				t.Setenv("LIVEPEER_ORCHESTRATOR_KEYSTORE_FILE", paths[1][0])
				t.Setenv("LIVEPEER_ORCHESTRATOR_KEYSTORE_PASSWORD_FILE", paths[1][1])
			}
			if source > 1 {
				args = append(args, "--keystore-file", paths[2][0], "--keystore-password-file", paths[2][1])
			}
			_, err := execute(t, args...)
			require.ErrorContains(t, err, "cannot decrypt keystore")
			require.NotContains(t, err.Error(), "wrong-secret")
			require.NoFileExists(t, p.RedeemerDB)
		})
	}
	for _, paths := range [][2]string{{}, {path, ""}, {"", passwordPath}} {
		p := paymentKeystoreParams(t, f.Server.URL)
		p.KeystoreFile, p.KeystorePasswordFile = paths[0], paths[1]
		p.DataDir = t.TempDir()
		err := Serve(t.Context(), p, io.Discard)
		if paths[1] == "" {
			require.ErrorContains(t, err, "local redemption requires --keystore-password-file")
		} else {
			require.ErrorContains(t, err, "keystore directory")
		}
		require.NotContains(t, err.Error(), "wrong-secret")
		require.NoFileExists(t, p.RedeemerDB)
		if paths[0] != "" || paths[1] != "" {
			// Either path alone requests on-chain redemption.
			p = Params{BootstrapSecret: "test", KeystoreFile: paths[0], KeystorePasswordFile: paths[1]}
			require.ErrorContains(t, p.Validate(), "requires --orchestrator-address")
		}
	}
	require.ErrorContains(t, (Params{BootstrapSecret: "test", KeystorePassword: new("")}).Validate(), "requires --orchestrator-address")
}

func TestDefaultStorageAndRecovery(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.Chmod(root, 0755))
	legacy := filepath.Join(root, "lpdb.sqlite3")
	require.NoError(t, os.WriteFile(legacy, []byte("legacy"), 0644))
	_, err := execute(t, "migrate", "up", "--data-dir", root)
	require.NoError(t, err)
	path := filepath.Join(root, "payments.sqlite")
	info, err := os.Stat(filepath.Dir(path))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0755), info.Mode().Perm(), "existing datadir permissions are preserved")
	require.FileExists(t, path)
	config := `{"Network":"arbitrum-one-mainnet","DataDir":".","KeystoreFile":"missing-key","KeystorePasswordFile":"missing-password","RPCURLFile":"missing-rpc","RunnerConfig":"missing-runners","BootstrapSecretFile":"missing-bootstrap"}`
	require.NoError(t, os.WriteFile(filepath.Join(root, "config.json"), []byte(config), 0600))
	out, err := execute(t, "redemptions", "--config", filepath.Join(root, "config.json"), "--network", "arbitrum-one-mainnet")
	require.NoError(t, err)
	require.JSONEq(t, "[]", out)
	var requests atomic.Int32
	rpc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		var request struct{ ID any }
		require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": "0x1"}))
	}))
	defer rpc.Close()
	require.NoError(t, os.WriteFile(filepath.Join(root, "new-rpc"), []byte(rpc.URL), 0600))
	_, err = execute(t, "redemptions", "--config", filepath.Join(root, "config.json"), "--retry-transaction", ethcommon.Hash{31: 1}.Hex(), "--submit", "--rpc-url-file", filepath.Join(root, "new-rpc"), "--chain-id", "2")
	require.ErrorContains(t, err, "chain ID", "explicit RPC file replaces the missing service credential")
	require.Equal(t, int32(1), requests.Load())
	data, err := os.ReadFile(legacy)
	require.NoError(t, err)
	require.Equal(t, "legacy", string(data))
	info, err = os.Stat(legacy)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0644), info.Mode().Perm())
	info, err = os.Stat(root)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0755), info.Mode().Perm())
}

func TestOnchainCommandDefaults(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, name := range []string{"CONFIG", "NETWORK", "DATA_DIR", "REDEEMER_DB"} {
		t.Setenv("LIVEPEER_ORCHESTRATOR_"+name, "")
	}
	root := filepath.Join(home, ".lpData", nodeconfig.Mainnet, "orchestrator")
	require.NoError(t, os.MkdirAll(root, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "config.toml"), []byte("Network = 'arbitrum-one-mainnet'\nRedeemerDB = 'custom.sqlite'"), 0600))
	_, err := execute(t, "migrate", "up")
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(root, "custom.sqlite"))
	output, err := execute(t, "redemptions")
	require.NoError(t, err)
	require.JSONEq(t, "[]", output)
	require.NoDirExists(t, filepath.Join(home, ".lpData", "offchain"))
	output, err = execute(t, "--print-config")
	require.NoError(t, err)
	require.Contains(t, output, `Network = "offchain"`)
}

func TestDisabledPaymentsDoNotCreateStorage(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")
	out, err := execute(t, "--data-dir", root, "--network", "arbitrum-one-mainnet", "--print-config")
	require.NoError(t, err)
	require.NotContains(t, out, "RedeemerDB")
	require.NoDirExists(t, root)
}

func TestChainMismatchBeforeStorage(t *testing.T) {
	rpc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct{ ID any }
		require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": "0x2"}))
	}))
	defer rpc.Close()
	p := paymentKeystoreParams(t, rpc.URL)
	p.KeystoreFile, p.KeystorePasswordFile = test.WriteKeystore(t, nil)
	p.RedeemerDB = filepath.Join(t.TempDir(), "missing", "payments.sqlite")
	require.ErrorContains(t, Serve(t.Context(), p, io.Discard), "chain ID")
	require.NoDirExists(t, filepath.Dir(p.RedeemerDB))
}

func TestRedeemerHeadersFileResolutionAndRedaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "redemption-headers")
	require.NoError(t, os.WriteFile(path, []byte("Authorization: Bearer submission-file-secret"), 0600))
	var p Params
	require.NoError(t, (boa.Cmd[Params]{Params: &p, RawArgs: []string{"--redeemer-headers-file", path}}).Validate())
	require.Equal(t, "Bearer submission-file-secret", http.Header(p.RedeemerHeaders).Get("Authorization"))
	output, err := execute(t, "--config=", "--redeemer-url", "https://redeemer.example", "--redeemer-headers-file", path, "--print-config")
	require.NoError(t, err)
	require.NotContains(t, output, "submission-file-secret")
	require.NotContains(t, output, path)
	_, err = execute(t, "--redeemer-headers", "Authorization: Bearer literal-secret", "--print-config")
	require.Error(t, err)
	require.NotContains(t, err.Error(), "literal-secret")
	require.NoError(t, os.Chmod(path, 0644))
	p.RedeemerHeadersFile = path
	p.RedeemerURL, _ = url.Parse("https://redeemer.example")
	require.ErrorContains(t, p.Validate(), "owner-only")
}
