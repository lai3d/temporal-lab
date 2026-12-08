// Package mockbank is an in-memory fake of "our core ledger + FX desk + a
// partner (correspondent) bank". It runs as a separate process so it survives
// worker restarts, which is what makes the durable-execution and idempotency
// demos honest.
//
// Every mutating endpoint requires an Idempotency-Key header. A repeated key
// returns the originally recorded response and does NOT re-apply the side
// effect. Transient (5xx) responses are not recorded, so a retry recomputes.
//
// Failure injection is driven by the beneficiary account prefix:
//
//	FLAKY-*   first 2 attempts per idempotency key return 503, then succeed
//	CLOSED-*  partner bank permanently rejects (422 ACCOUNT_CLOSED)
//	SLOW-*    partner bank takes SlowDelay before answering
package mockbank

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

type cached struct {
	status int
	body   []byte
}

type Server struct {
	SlowDelay time.Duration
	Log       *log.Logger

	mu        sync.Mutex
	balances  map[string]int64 // our customers' accounts, minor units
	credited  map[string]int64 // what the partner bank credited, by beneficiary
	idem      map[string]cached
	attempts  map[string]int // requests seen per idempotency key
	applied   map[string]int // side effects actually applied, per endpoint
	replays   int
	transient int
}

func New(logger *log.Logger) *Server {
	return &Server{
		SlowDelay: 6 * time.Second,
		Log:       logger,
		balances: map[string]int64{
			"SG-OPS-001":   10_000_000_00, // SGD 10m
			"SG-SMALL-002": 1_000_00,      // SGD 1,000
		},
		credited: map[string]int64{},
		idem:     map[string]cached{},
		attempts: map[string]int{},
		applied:  map[string]int{},
	}
}

// Error body for 4xx business failures.
type APIError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type DebitReq struct {
	Account  string `json:"account"`
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}
type TxnResp struct {
	TxnID string `json:"txn_id"`
}
type FXReq struct {
	Amount int64  `json:"amount"`
	From   string `json:"from"`
	To     string `json:"to"`
}
type FXResp struct {
	QuoteID      string `json:"quote_id"`
	RateMicros   int64  `json:"rate_micros"` // rate * 1e6
	TargetAmount int64  `json:"target_amount"`
}
type CreditReq struct {
	Beneficiary string `json:"beneficiary"`
	Amount      int64  `json:"amount"`
	Currency    string `json:"currency"`
}
type NotifyReq struct {
	TransferID string `json:"transfer_id"`
	Message    string `json:"message"`
}

// Fixed demo rates, micros (1e-6).
var rates = map[string]int64{
	"SGD/USD": 740_000,
	"SGD/EUR": 690_000,
	"SGD/SGD": 1_000_000,
	"USD/SGD": 1_351_000,
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/debits", s.idempotent("debit", s.debit))
	mux.HandleFunc("POST /v1/refunds", s.idempotent("refund", s.refund))
	mux.HandleFunc("POST /v1/fx/convert", s.idempotent("fx", s.fx))
	mux.HandleFunc("POST /v1/partner/credits", s.idempotent("credit", s.credit))
	mux.HandleFunc("POST /v1/notifications", s.idempotent("notify", s.notify))
	mux.HandleFunc("GET /v1/state", s.state)
	return mux
}

type handlerFn func(key string, body []byte) (int, any)

func (s *Server) idempotent(name string, fn handlerFn) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		if key == "" {
			writeJSON(w, 400, APIError{"MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header required"})
			return
		}
		body, _ := io.ReadAll(r.Body)

		s.mu.Lock()
		s.attempts[key]++
		attempt := s.attempts[key]
		if c, ok := s.idem[key]; ok {
			s.replays++
			s.mu.Unlock()
			s.Log.Printf("[%s] key=%s attempt=%d -> idempotent replay (side effect NOT re-applied)", name, key, attempt)
			w.Header().Set("Idempotent-Replay", "true")
			writeRaw(w, c.status, c.body)
			return
		}
		s.mu.Unlock()

		// Slow partner: sleep outside the lock, then re-check the cache.
		if name == "credit" {
			var cr CreditReq
			_ = json.Unmarshal(body, &cr)
			if strings.HasPrefix(cr.Beneficiary, "SLOW-") {
				s.Log.Printf("[%s] key=%s attempt=%d slow partner, sleeping %s", name, key, attempt, s.SlowDelay)
				time.Sleep(s.SlowDelay)
			}
		}

		s.mu.Lock()
		defer s.mu.Unlock()
		if c, ok := s.idem[key]; ok {
			s.replays++
			w.Header().Set("Idempotent-Replay", "true")
			writeRaw(w, c.status, c.body)
			return
		}
		status, resp := fn(key, body)
		b, _ := json.Marshal(resp)
		if status < 500 {
			s.idem[key] = cached{status, b}
			if status < 300 {
				s.applied[name]++
			}
		} else {
			s.transient++
		}
		s.Log.Printf("[%s] key=%s attempt=%d -> %d %s", name, key, attempt, status, b)
		writeRaw(w, status, b)
	}
}

// --- handlers below run with s.mu held ---

func (s *Server) debit(key string, body []byte) (int, any) {
	var req DebitReq
	if err := json.Unmarshal(body, &req); err != nil {
		return 400, APIError{"BAD_REQUEST", err.Error()}
	}
	bal, ok := s.balances[req.Account]
	if !ok {
		return 422, APIError{"INVALID_ACCOUNT", "unknown account " + req.Account}
	}
	if bal < req.Amount {
		return 422, APIError{"INSUFFICIENT_FUNDS", fmt.Sprintf("balance %d < %d", bal, req.Amount)}
	}
	s.balances[req.Account] = bal - req.Amount
	return 200, TxnResp{"DBT-" + key}
}

func (s *Server) refund(key string, body []byte) (int, any) {
	var req DebitReq
	if err := json.Unmarshal(body, &req); err != nil {
		return 400, APIError{"BAD_REQUEST", err.Error()}
	}
	s.balances[req.Account] += req.Amount
	return 200, TxnResp{"RFD-" + key}
}

func (s *Server) fx(key string, body []byte) (int, any) {
	var req FXReq
	if err := json.Unmarshal(body, &req); err != nil {
		return 400, APIError{"BAD_REQUEST", err.Error()}
	}
	r, ok := rates[req.From+"/"+req.To]
	if !ok {
		return 422, APIError{"UNSUPPORTED_PAIR", req.From + "/" + req.To}
	}
	return 200, FXResp{QuoteID: "FXQ-" + key, RateMicros: r, TargetAmount: req.Amount * r / 1_000_000}
}

func (s *Server) credit(key string, body []byte) (int, any) {
	var req CreditReq
	if err := json.Unmarshal(body, &req); err != nil {
		return 400, APIError{"BAD_REQUEST", err.Error()}
	}
	switch {
	case strings.HasPrefix(req.Beneficiary, "FLAKY-") && s.attempts[key] <= 2:
		return 503, APIError{"PARTNER_UNAVAILABLE", "partner bank gateway timeout"}
	case strings.HasPrefix(req.Beneficiary, "CLOSED-"):
		return 422, APIError{"ACCOUNT_CLOSED", "beneficiary account is closed"}
	}
	s.credited[req.Beneficiary] += req.Amount
	return 200, TxnResp{"CRD-" + key}
}

func (s *Server) notify(key string, body []byte) (int, any) {
	var req NotifyReq
	_ = json.Unmarshal(body, &req)
	return 200, TxnResp{"NTF-" + key}
}

type State struct {
	Balances  map[string]int64 `json:"balances"`
	Credited  map[string]int64 `json:"partner_credited"`
	Applied   map[string]int   `json:"side_effects_applied"`
	Attempts  map[string]int   `json:"requests_per_key"`
	Replays   int              `json:"idempotent_replays"`
	Transient int              `json:"transient_errors_returned"`
}

func (s *Server) state(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	writeJSON(w, 200, State{s.balances, s.credited, s.applied, s.attempts, s.replays, s.transient})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	b, _ := json.Marshal(v)
	writeRaw(w, status, b)
}

func writeRaw(w http.ResponseWriter, status int, b []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

// Test helpers.
func (s *Server) Balance(acct string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.balances[acct]
}
func (s *Server) Credited(acct string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.credited[acct]
}
func (s *Server) Attempts(key string) int { s.mu.Lock(); defer s.mu.Unlock(); return s.attempts[key] }
