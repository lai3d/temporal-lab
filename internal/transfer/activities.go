package transfer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"temporal-lab/internal/mockbank"
)

// Activities hold dependencies (HTTP client, base URL). Activities are where
// ALL side effects live: network, DB, clock, randomness. They are retried by
// Temporal, so each one must be idempotent: every call carries an
// Idempotency-Key derived from TransferID + step, never from the attempt.
type Activities struct {
	BankURL string
	HTTP    *http.Client
}

func NewActivities(bankURL string) *Activities {
	return &Activities{BankURL: bankURL, HTTP: &http.Client{Timeout: 30 * time.Second}}
}

type DebitInput struct {
	IdempotencyKey string
	Account        string
	Amount         int64
	Currency       string
}

type FXInput struct {
	IdempotencyKey string
	Amount         int64
	From, To       string
}

type CreditInput struct {
	IdempotencyKey string
	Beneficiary    string
	Amount         int64
	Currency       string
}

type NotifyInput struct {
	IdempotencyKey string
	TransferID     string
	Message        string
}

type ScreenInput struct {
	TransferID  string
	Beneficiary string
}

func (a *Activities) DebitAccount(ctx context.Context, in DebitInput) (string, error) {
	var out mockbank.TxnResp
	err := a.post(ctx, "/v1/debits", in.IdempotencyKey,
		mockbank.DebitReq{Account: in.Account, Amount: in.Amount, Currency: in.Currency}, &out)
	return out.TxnID, err
}

func (a *Activities) RefundDebit(ctx context.Context, in DebitInput) (string, error) {
	var out mockbank.TxnResp
	err := a.post(ctx, "/v1/refunds", in.IdempotencyKey,
		mockbank.DebitReq{Account: in.Account, Amount: in.Amount, Currency: in.Currency}, &out)
	return out.TxnID, err
}

func (a *Activities) ConvertFX(ctx context.Context, in FXInput) (mockbank.FXResp, error) {
	var out mockbank.FXResp
	err := a.post(ctx, "/v1/fx/convert", in.IdempotencyKey,
		mockbank.FXReq{Amount: in.Amount, From: in.From, To: in.To}, &out)
	return out, err
}

func (a *Activities) CreditBeneficiary(ctx context.Context, in CreditInput) (string, error) {
	var out mockbank.TxnResp
	err := a.post(ctx, "/v1/partner/credits", in.IdempotencyKey,
		mockbank.CreditReq{Beneficiary: in.Beneficiary, Amount: in.Amount, Currency: in.Currency}, &out)
	return out.TxnID, err
}

func (a *Activities) SendNotification(ctx context.Context, in NotifyInput) error {
	var out mockbank.TxnResp
	return a.post(ctx, "/v1/notifications", in.IdempotencyKey,
		mockbank.NotifyReq{TransferID: in.TransferID, Message: in.Message}, &out)
}

// ScreenSanctions is the step added in "v1" of the workflow (see versioning
// demo). Local, pure check; a real one would call a screening vendor.
func (a *Activities) ScreenSanctions(ctx context.Context, in ScreenInput) (string, error) {
	if strings.Contains(strings.ToUpper(in.Beneficiary), "SANCTIONED") {
		return "", temporal.NewNonRetryableApplicationError("beneficiary on sanctions list", ErrSanctionsHit, nil)
	}
	return "CLEAR", nil
}

// post maps HTTP outcomes onto Temporal retry semantics:
//   - network error / 5xx  -> plain error  -> retried per RetryPolicy
//   - 422 business error   -> NonRetryableApplicationError(type=code) -> fails fast
func (a *Activities) post(ctx context.Context, path, key string, req, out any) error {
	info := activity.GetInfo(ctx)
	logger := activity.GetLogger(ctx)
	logger.Info("calling bank", "path", path, "key", key, "attempt", info.Attempt)

	b, _ := json.Marshal(req)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.BankURL+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Idempotency-Key", key)

	resp, err := a.HTTP.Do(httpReq)
	if err != nil {
		return fmt.Errorf("bank unreachable: %w", err) // retryable
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode >= 500:
		return fmt.Errorf("bank %s returned %d (attempt %d)", path, resp.StatusCode, info.Attempt) // retryable
	case resp.StatusCode >= 400:
		var apiErr mockbank.APIError
		_ = json.NewDecoder(resp.Body).Decode(&apiErr)
		return temporal.NewNonRetryableApplicationError(apiErr.Message, apiErr.Code, nil)
	}
	if resp.Header.Get("Idempotent-Replay") == "true" {
		logger.Info("bank returned idempotent replay", "key", key)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
