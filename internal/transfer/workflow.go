package transfer

import (
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"temporal-lab/internal/mockbank"
)

const (
	TaskQueue    = "cross-border-transfer"
	WorkflowName = "CrossBorderTransfer"

	// Transfers at or above this (minor units) wait for a human approval signal.
	ApprovalThreshold int64 = 50_000_00

	SignalApproval = "approval"
	QueryStatus    = "status"

	ErrInsufficientFunds = "INSUFFICIENT_FUNDS"
	ErrInvalidAccount    = "INVALID_ACCOUNT"
	ErrAccountClosed     = "ACCOUNT_CLOSED"
	ErrSanctionsHit      = "SANCTIONS_HIT"
	ErrUnsupportedPair   = "UNSUPPORTED_PAIR"
)

type TransferInput struct {
	TransferID     string
	FromAccount    string
	Beneficiary    string
	Amount         int64 // minor units of SourceCurrency
	SourceCurrency string
	TargetCurrency string
}

type ApprovalSignal struct {
	Approved bool
	Approver string
	Reason   string
}

// TransferStatus is what the "status" query returns. It is plain workflow
// state; it is rebuilt deterministically on replay.
type TransferStatus struct {
	Stage            string
	ApprovalRequired bool
	Approver         string
	SanctionsChecked bool
	DebitTxn         string
	FXQuote          string
	TargetAmount     int64
	CreditTxn        string
	RefundTxn        string
	Error            string
}

// Mode selects which version of the workflow code this worker runs. In real
// life these would be successive commits; here they are flags so the
// versioning demo can swap code under a running workflow.
type Mode string

const (
	ModeV0       Mode = "v0"        // original: no sanctions screening
	ModeV1Unsafe Mode = "v1-unsafe" // adds screening WITHOUT GetVersion -> breaks running workflows
	ModeV1       Mode = "v1"        // adds screening behind workflow.GetVersion -> safe
)

var activityRetry = &temporal.RetryPolicy{
	InitialInterval:    time.Second,
	BackoffCoefficient: 2.0,
	MaximumInterval:    30 * time.Second,
	MaximumAttempts:    10,
	// Belt and braces: activities already return NonRetryableApplicationError
	// for these, but listing them documents intent at the call site.
	NonRetryableErrorTypes: []string{ErrInsufficientFunds, ErrInvalidAccount, ErrAccountClosed, ErrSanctionsHit, ErrUnsupportedPair},
}

func ao(startToClose time.Duration, rp *temporal.RetryPolicy) workflow.ActivityOptions {
	return workflow.ActivityOptions{
		StartToCloseTimeout:    startToClose,     // max for ONE attempt
		ScheduleToCloseTimeout: 10 * time.Minute, // cap across ALL attempts
		RetryPolicy:            rp,
	}
}

// NewWorkflow returns the workflow implementation for a code version. All
// modes are registered under the same workflow type name.
func NewWorkflow(mode Mode) func(workflow.Context, TransferInput) (TransferStatus, error) {
	return func(ctx workflow.Context, in TransferInput) (TransferStatus, error) {
		return run(ctx, in, mode)
	}
}

func run(ctx workflow.Context, in TransferInput, mode Mode) (TransferStatus, error) {
	logger := workflow.GetLogger(ctx)
	var a *Activities // nil receiver: only used to name the activity methods

	st := TransferStatus{Stage: "STARTED"}
	if err := workflow.SetQueryHandler(ctx, QueryStatus, func() (TransferStatus, error) { return st, nil }); err != nil {
		return st, err
	}
	key := func(step string) string { return in.TransferID + ":" + step }

	// ---- v1 change: sanctions screening before anything else ----------------
	screen := false
	switch mode {
	case ModeV1Unsafe:
		screen = true
	case ModeV1:
		// Histories recorded before this change return DefaultVersion (-1) and
		// keep the old path; new executions record a marker and get 1.
		screen = workflow.GetVersion(ctx, "sanctions-screening", workflow.DefaultVersion, 1) == 1
	}
	if screen {
		st.Stage = "SCREENING"
		sctx := workflow.WithActivityOptions(ctx, ao(10*time.Second, activityRetry))
		if err := workflow.ExecuteActivity(sctx, a.ScreenSanctions, ScreenInput{in.TransferID, in.Beneficiary}).Get(ctx, nil); err != nil {
			return fail(&st, "SCREENING_FAILED", err)
		}
		st.SanctionsChecked = true
	}

	// ---- manual approval for large amounts ----------------------------------
	if in.Amount >= ApprovalThreshold {
		st.ApprovalRequired = true
		st.Stage = "AWAITING_APPROVAL"
		var sig ApprovalSignal
		timedOut := false

		tctx, cancelTimer := workflow.WithCancel(ctx)
		timer := workflow.NewTimer(tctx, 24*time.Hour)
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(workflow.GetSignalChannel(ctx, SignalApproval), func(c workflow.ReceiveChannel, _ bool) {
			c.Receive(ctx, &sig)
		})
		sel.AddFuture(timer, func(workflow.Future) { timedOut = true })
		sel.Select(ctx)
		cancelTimer()

		if timedOut || !sig.Approved {
			st.Stage = "REJECTED"
			st.Approver = sig.Approver
			logger.Info("transfer not approved", "timedOut", timedOut, "approver", sig.Approver)
			return st, temporal.NewApplicationError("transfer not approved", "NOT_APPROVED")
		}
		st.Approver = sig.Approver
	}

	// ---- 1. debit source account ---------------------------------------------
	st.Stage = "DEBITING"
	dctx := workflow.WithActivityOptions(ctx, ao(10*time.Second, activityRetry))
	debit := DebitInput{key("debit"), in.FromAccount, in.Amount, in.SourceCurrency}
	if err := workflow.ExecuteActivity(dctx, a.DebitAccount, debit).Get(ctx, &st.DebitTxn); err != nil {
		return fail(&st, "DEBIT_FAILED", err) // nothing to compensate yet
	}

	// From here on, any failure must refund the debit (saga compensation).
	compensate := func(cause error) (TransferStatus, error) {
		st.Stage = "COMPENSATING"
		// Compensation must eventually succeed: retry forever (MaximumAttempts 0),
		// bounded per-attempt. A disconnected context means it still runs if the
		// workflow itself was cancelled.
		rctx, _ := workflow.NewDisconnectedContext(ctx)
		rctx = workflow.WithActivityOptions(rctx, workflow.ActivityOptions{
			StartToCloseTimeout: 10 * time.Second,
			RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute},
		})
		refund := DebitInput{key("refund"), in.FromAccount, in.Amount, in.SourceCurrency}
		if err := workflow.ExecuteActivity(rctx, a.RefundDebit, refund).Get(rctx, &st.RefundTxn); err != nil {
			return fail(&st, "COMPENSATION_FAILED", err)
		}
		notifyBestEffort(ctx, in, key("notify-failed"), "transfer failed, funds returned")
		return fail(&st, "FAILED_COMPENSATED", cause)
	}

	// ---- 2. FX conversion -----------------------------------------------------
	st.Stage = "CONVERTING"
	var quote mockbank.FXResp
	fxctx := workflow.WithActivityOptions(ctx, ao(10*time.Second, activityRetry))
	if err := workflow.ExecuteActivity(fxctx, a.ConvertFX, FXInput{key("fx"), in.Amount, in.SourceCurrency, in.TargetCurrency}).Get(ctx, &quote); err != nil {
		return compensate(err)
	}
	st.FXQuote, st.TargetAmount = quote.QuoteID, quote.TargetAmount

	// ---- 3. credit beneficiary at partner bank --------------------------------
	st.Stage = "CREDITING"
	cctx := workflow.WithActivityOptions(ctx, ao(10*time.Second, activityRetry))
	credit := CreditInput{key("credit"), in.Beneficiary, quote.TargetAmount, in.TargetCurrency}
	if err := workflow.ExecuteActivity(cctx, a.CreditBeneficiary, credit).Get(ctx, &st.CreditTxn); err != nil {
		return compensate(err)
	}

	// ---- 4. notify (best effort; never fails the transfer) --------------------
	notifyBestEffort(ctx, in, key("notify"), fmt.Sprintf("credited %d %s", quote.TargetAmount, in.TargetCurrency))
	st.Stage = "COMPLETED"
	return st, nil
}

func notifyBestEffort(ctx workflow.Context, in TransferInput, key, msg string) {
	nctx := workflow.WithActivityOptions(ctx, ao(5*time.Second, &temporal.RetryPolicy{MaximumAttempts: 3}))
	var a *Activities
	if err := workflow.ExecuteActivity(nctx, a.SendNotification, NotifyInput{key, in.TransferID, msg}).Get(ctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("notification failed; ignoring", "error", err)
	}
}

func fail(st *TransferStatus, stage string, err error) (TransferStatus, error) {
	st.Stage = stage
	st.Error = rootCause(err)
	return *st, temporal.NewNonRetryableApplicationError(stage+": "+st.Error, stage, err)
}

func rootCause(err error) string {
	var appErr *temporal.ApplicationError
	if errors.As(err, &appErr) {
		return appErr.Type() + ": " + appErr.Message()
	}
	return err.Error()
}
