package orchestrator

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"

	ethcommon "github.com/ethereum/go-ethereum/common"
	"github.com/livepeer/node/eth"
	"github.com/livepeer/node/internal/observability"
	"github.com/livepeer/node/pm"
)

func paymentPrice(price priceInfo) (int64, bool) {
	if price.Price == "" || price.Price == "0" {
		return 0, false
	}
	value, err := price.Price.Int64()
	return value, err == nil && value > 0
}

func (s *Server) challenge(w http.ResponseWriter, r *http.Request, appID string, quote appQuote) {
	if status, err := s.registry.checkCapacity(appID); err != nil {
		failReservation(w, r, status, err)
		return
	}
	if s.payment == nil {
		fail(w, http.StatusServiceUnavailable, "on-chain payment is unavailable")
		return
	}
	payerRaw := r.Header.Get("Livepeer-Payer-Address")
	if !eth.ValidAddress(payerRaw) {
		fail(w, http.StatusPaymentRequired, "Livepeer-Payer-Address is required")
		return
	}
	manifest := "session_" + randomID(10)
	wei, _ := paymentPrice(quote.priceInfo)
	tokens, ok := tokenRates(quote.priceInfo)
	if !ok {
		fail(w, http.StatusConflict, "runner price changed; request a new payment challenge")
		return
	}
	challenge, err := s.payment.makeAppChallenge(r.Context(), appID, manifest, ethcommon.HexToAddress(payerRaw), wei, quote.Unit, tokens, s.registry.service, quote.registration)
	if err != nil {
		observability.Outcome(r, paymentAppOutcome(err))
		s.logger.Warn("payment challenge failed", "event", "payment_challenge", "operation", "challenge", "runner_id", s.registry.identity(appID, manifest).Runner, "app_id", appID, "outcome", paymentOutcome(err), "error_kind", observability.ErrorKind(err))
		failPaymentChallenge(w, err, http.StatusBadGateway, "payment challenge unavailable")
		return
	}
	writeJSON(w, http.StatusPaymentRequired, challenge)
}

func failPaymentChallenge(w http.ResponseWriter, err error, status int, message string) {
	switch {
	case errors.Is(err, pm.ErrPayerUnavailable):
		fail(w, http.StatusBadRequest, pm.ErrPayerUnavailable.Error())
	case errors.Is(err, errQuoteUnpayable):
		fail(w, http.StatusBadRequest, errQuoteUnpayable.Error())
	default:
		fail(w, status, message)
	}
}

func (s *Server) paidReceipt(w http.ResponseWriter, r *http.Request, appID string, price priceInfo) (string, bool) {
	manifest, err := ManifestFromSegment(r.Header.Get("Livepeer-Segment"))
	if err != nil {
		fail(w, http.StatusPaymentRequired, "invalid segment credentials")
		return "", false
	}
	info, err := s.payment.ChallengeInfo(manifest)
	wei, _ := paymentPrice(price)
	tokens, ratesOK := tokenRates(price)
	if err != nil || !ratesOK || info.Price.PricePerUnit != wei || info.Price.UnitsPerPrice != 1 || info.TokenPrice != tokens {
		fail(w, http.StatusConflict, "runner price changed; request a new payment challenge")
		return "", false
	}
	if _, _, err := s.payment.Receive(r.Context(), appID, manifest, r.Header.Get("Livepeer-Payment"), r.Header.Get("Livepeer-Segment")); err != nil {
		observability.Outcome(r, paymentAppOutcome(err))
		status := http.StatusBadRequest
		if errors.Is(err, ErrMissingChallenge) {
			status = http.StatusNotFound
		}
		if errors.Is(err, ErrInvalidPayment) {
			status = http.StatusForbidden
		}
		if errors.Is(err, errPaymentTicketCapacity) {
			status = http.StatusServiceUnavailable
		}
		fail(w, status, err.Error())
		return "", false
	}
	return manifest, true
}

func (s *Server) reservePaid(w http.ResponseWriter, r *http.Request) bool {
	appID := r.PathValue("app_id")
	mode, status, err := s.registry.ModeForRunner(appID)
	if err != nil {
		fail(w, status, err.Error())
		return true
	}
	if mode != "persistent" {
		fail(w, http.StatusBadRequest, "runner is not persistent")
		return true
	}
	price, status, err := s.reservationPrice(r, appID)
	if err != nil {
		fail(w, status, err.Error())
		return true
	}
	if _, paid := paymentPrice(price.priceInfo); !paid {
		return false
	}
	if r.Header.Get("Livepeer-Payment") == "" || r.Header.Get("Livepeer-Segment") == "" {
		s.challenge(w, r, appID, price)
		return true
	}
	manifest, err := ManifestFromSegment(r.Header.Get("Livepeer-Segment"))
	if err != nil {
		fail(w, 403, "invalid segment credentials")
		return true
	}
	id, appURL, controlURL, status, err := s.registry.reserveWithPrice(appID, manifest, &price, "persistent")
	if err != nil {
		failReservation(w, r, status, err)
		return true
	}
	if _, ok := s.paidReceipt(w, r, appID, price.priceInfo); !ok {
		s.registry.ReleaseBySession(id)
		return true
	}
	if err := s.payment.Charge(r.Context(), id, time.Now()); err != nil {
		observability.Outcome(r, paymentAppOutcome(err))
		s.registry.ReleaseBySession(id)
		fail(w, 402, "insufficient payment balance")
		return true
	}
	if !s.registry.activateSession(appID, id) {
		fail(w, 404, "session ended during payment")
		return true
	}
	writeJSON(w, http.StatusOK, map[string]string{"session_id": id, "app_url": appURL, "control_url": controlURL})
	return true
}

func (s *Server) proxyPaidSingleShot(w http.ResponseWriter, r *http.Request) bool {
	appID := r.PathValue("app_id")
	mode, status, err := s.registry.ModeForRunner(appID)
	if err != nil {
		fail(w, status, err.Error())
		return true
	}
	if mode != "single-shot" {
		fail(w, http.StatusBadRequest, "runner is not single-shot")
		return true
	}
	price, status, err := s.reservationPrice(r, appID)
	if err != nil {
		fail(w, status, err.Error())
		return true
	}
	if _, paid := paymentPrice(price.priceInfo); !paid {
		return false
	}
	if r.Header.Get("Livepeer-Payment") == "" || r.Header.Get("Livepeer-Segment") == "" {
		s.challenge(w, r, appID, price)
		return true
	}
	manifest, err := ManifestFromSegment(r.Header.Get("Livepeer-Segment"))
	if err != nil {
		fail(w, 403, "invalid segment credentials")
		return true
	}
	id, _, _, status, err := s.registry.reserveWithPrice(appID, manifest, &price, "single-shot")
	if err != nil {
		failReservation(w, r, status, err)
		return true
	}
	defer s.registry.ReleaseBySession(id, "completed")
	if _, ok := s.paidReceipt(w, r, appID, price.priceInfo); !ok {
		return true
	}
	if price.priceInfo.Unit == "tokens" {
		if err := prepareTokenStream(r); err != nil {
			fail(w, http.StatusBadRequest, err.Error())
			return true
		}
	} else if err := s.payment.Charge(r.Context(), id, time.Now()); err != nil {
		observability.Outcome(r, paymentAppOutcome(err))
		fail(w, 402, "insufficient payment balance")
		return true
	}
	if !s.registry.activateSession(appID, id) {
		fail(w, 404, "session ended during payment")
		return true
	}
	if price.priceInfo.Unit == "tokens" {
		ctx, cancel := context.WithCancel(r.Context())
		grace := s.tokenGrace
		if grace <= 0 {
			grace = 10 * time.Second
		}
		r = r.WithContext(context.WithValue(ctx, tokenMeterKey{}, &tokenMeter{engine: s.payment, manifest: id, grace: grace, cancel: cancel}))
		defer cancel()
	}
	target, token, status, err := s.registry.sessionTarget(appID, id)
	if err != nil {
		fail(w, status, err.Error())
		return true
	}
	control := s.registry.runnerServiceURL() + "/runner/" + url.PathEscape(appID) + "/session/" + url.PathEscape(id)
	s.proxy(w, r, s.runnerTransport, target, r.PathValue("app_path"), appID, id, token, control)
	return true
}

func (s *Server) sessionMeter(w http.ResponseWriter, r *http.Request) {
	if s.payment == nil {
		fail(w, http.StatusNotFound, "payment unavailable")
		return
	}
	appID, manifest := r.PathValue("app_id"), r.PathValue("session_id")
	if err := s.payment.AuthorizeSegment(manifest, r.Header.Get("Livepeer-Segment")); err != nil {
		status := http.StatusForbidden
		if errors.Is(err, ErrMissingChallenge) {
			status = http.StatusNotFound
		}
		fail(w, status, err.Error())
		return
	}
	if _, _, _, err := s.registry.sessionTarget(appID, manifest); err != nil {
		fail(w, http.StatusNotFound, "session not found")
		return
	}
	deadline := time.Now().Add(5 * time.Second)
	meter, err := s.payment.TokenMeter(manifest)
	if err != nil {
		fail(w, http.StatusNotFound, "payment challenge not found")
		return
	}
	var seen uint64
	for time.Now().Before(deadline) {
		next, err := s.payment.TokenMeter(manifest)
		if err != nil {
			fail(w, http.StatusNotFound, "payment challenge not found")
			return
		}
		if next != meter || next.WaitingWei != "0" {
			writeJSON(w, http.StatusOK, next)
			return
		}
		ctx, cancel := context.WithDeadline(r.Context(), deadline)
		seen, err = s.payment.WaitForCredit(ctx, manifest, seen)
		cancel()
		if errors.Is(err, ErrMissingChallenge) {
			fail(w, http.StatusNotFound, "payment challenge not found")
			return
		}
		meter = next
	}
	writeJSON(w, http.StatusOK, meter)
}

func (s *Server) sessionPayment(w http.ResponseWriter, r *http.Request) {
	if s.payment == nil {
		fail(w, 404, "payment unavailable")
		return
	}
	appID, manifest := r.PathValue("app_id"), r.PathValue("session_id")
	price, status, err := s.registry.PriceForSession(appID, manifest)
	if err != nil {
		fail(w, status, err.Error())
		return
	}
	if price.Unit == "fixed" {
		fail(w, http.StatusConflict, "fixed-price sessions do not accept follow-up payments")
		return
	}
	if _, ok := s.paidReceipt(w, r, appID, price); !ok {
		return
	}
	challenge, err := s.payment.ChallengeForManifest(appID, manifest, s.registry.service)
	if err != nil {
		fail(w, 500, "payment params unavailable")
		return
	}
	writeJSON(w, http.StatusOK, challenge)
}

func (s *Server) refreshPayment(w http.ResponseWriter, r *http.Request) {
	if s.payment == nil {
		fail(w, 404, "payment unavailable")
		return
	}
	var request struct {
		PayerAddress string `json:"sender"`
		ManifestID   string `json:"manifest_id"`
	}
	if err := decode(r, &request); err != nil || !eth.ValidAddress(request.PayerAddress) || !validRouteID(request.ManifestID) {
		fail(w, 400, "invalid refresh request")
		return
	}
	challenge, err := s.payment.RefreshChallenge(r.Context(), request.ManifestID, ethcommon.HexToAddress(request.PayerAddress), s.registry.service)
	if err != nil {
		if errors.Is(err, ErrMissingChallenge) || errors.Is(err, ErrInvalidPayment) {
			fail(w, http.StatusNotFound, "payment challenge not found")
		} else {
			failPaymentChallenge(w, err, http.StatusBadGateway, "payment challenge unavailable")
		}
		return
	}
	writeJSON(w, http.StatusOK, challenge)
}

func (s *Server) ChargePaidSessions(ctx context.Context) {
	if s.payment == nil {
		return
	}
	for _, id := range s.registry.PaidSessions() {
		if err := s.payment.Charge(ctx, id, time.Now()); err != nil && !errors.Is(err, ErrFixedAlreadyCharged) {
			s.logger.Warn("paid session ended", "event", "payment_billing", "operation", "charge", "session_id", id, "outcome", paymentOutcome(err), "error_kind", observability.ErrorKind(err))
			reason := "billing_error"
			if errors.Is(err, ErrInsufficientBalance) {
				reason = "insufficient_balance"
			}
			s.registry.ReleaseBySession(id, reason)
		}
	}
}

func (s *Server) reservationPrice(r *http.Request, appID string) (appQuote, int, error) {
	if s.payment != nil && r.Header.Get("Livepeer-Payment") != "" && r.Header.Get("Livepeer-Segment") != "" {
		manifest, err := ManifestFromSegment(r.Header.Get("Livepeer-Segment"))
		if err != nil {
			return appQuote{}, http.StatusForbidden, err
		}
		quote, err := s.payment.challengeQuote(appID, manifest)
		if err != nil {
			return appQuote{}, http.StatusForbidden, ErrMissingChallenge
		}
		return quote, http.StatusOK, nil
	}
	return s.registry.quoteForApp(appID)
}
