package transfer

import (
	"io"
	"log"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"temporal-lab/internal/mockbank"
)

// newEnv wires the workflow to REAL activities talking to an in-process mock
// bank, so retries/idempotency are exercised for real (only the workflow clock
// is virtual).
func newEnv(t *testing.T, mode Mode) (*testsuite.TestWorkflowEnvironment, *mockbank.Server, string) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	bank := mockbank.New(log.New(io.Discard, "", 0))
	bank.SlowDelay = 0
	srv := httptest.NewServer(bank.Handler())
	t.Cleanup(srv.Close)
	env.RegisterWorkflowWithOptions(NewWorkflow(mode), workflow.RegisterOptions{Name: WorkflowName})
	env.RegisterActivity(NewActivities(srv.URL))
	return env, bank, srv.URL
}

func input(id, to string, amount int64) TransferInput {
	return TransferInput{TransferID: id, FromAccount: "SG-OPS-001", Beneficiary: to,
		Amount: amount, SourceCurrency: "SGD", TargetCurrency: "USD"}
}

func result(t *testing.T, env *testsuite.TestWorkflowEnvironment) TransferStatus {
	var st TransferStatus
	v, err := env.QueryWorkflow(QueryStatus)
	require.NoError(t, err)
	require.NoError(t, v.Get(&st))
	return st
}

func TestHappyPath(t *testing.T) {
	env, bank, _ := newEnv(t, ModeV1)
	env.ExecuteWorkflow(WorkflowName, input("T-happy", "US-ACME-001", 100_000))
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	st := result(t, env)
	require.Equal(t, "COMPLETED", st.Stage)
	require.Equal(t, int64(74_000), st.TargetAmount) // 1000.00 SGD * 0.74
	require.True(t, st.SanctionsChecked)
	require.Equal(t, int64(10_000_000_00-100_000), bank.Balance("SG-OPS-001"))
}

func TestTransientCreditFailureIsRetried(t *testing.T) {
	env, bank, _ := newEnv(t, ModeV1)
	env.ExecuteWorkflow(WorkflowName, input("T-flaky", "FLAKY-US-002", 100_000))
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, "COMPLETED", result(t, env).Stage)
	require.Equal(t, 3, bank.Attempts("T-flaky:credit")) // 503, 503, 200
	require.Equal(t, int64(74_000), bank.Credited("FLAKY-US-002"))
}

func TestPermanentCreditFailureCompensates(t *testing.T) {
	env, bank, _ := newEnv(t, ModeV1)
	env.ExecuteWorkflow(WorkflowName, input("T-closed", "CLOSED-US-003", 100_000))
	require.Error(t, env.GetWorkflowError())
	st := result(t, env)
	require.Equal(t, "FAILED_COMPENSATED", st.Stage)
	require.NotEmpty(t, st.RefundTxn)
	require.Equal(t, 1, bank.Attempts("T-closed:credit")) // non-retryable: no retries
	require.Equal(t, int64(10_000_000_00), bank.Balance("SG-OPS-001"))
}

func TestInsufficientFundsFailsWithoutCompensation(t *testing.T) {
	env, _, _ := newEnv(t, ModeV1)
	in := input("T-nsf", "US-ACME-001", 5_000_00)
	in.FromAccount = "SG-SMALL-002"
	env.ExecuteWorkflow(WorkflowName, in)
	require.Error(t, env.GetWorkflowError())
	st := result(t, env)
	require.Equal(t, "DEBIT_FAILED", st.Stage)
	require.Empty(t, st.RefundTxn)
}

func TestLargeTransferWaitsForApproval(t *testing.T) {
	env, _, _ := newEnv(t, ModeV1)
	env.RegisterDelayedCallback(func() {
		st := result(t, env)
		require.Equal(t, "AWAITING_APPROVAL", st.Stage)
		env.SignalWorkflow(SignalApproval, ApprovalSignal{Approved: true, Approver: "cfo"})
	}, time.Hour)
	env.ExecuteWorkflow(WorkflowName, input("T-big", "US-ACME-001", 80_000_00))
	require.NoError(t, env.GetWorkflowError())
	st := result(t, env)
	require.Equal(t, "COMPLETED", st.Stage)
	require.Equal(t, "cfo", st.Approver)
}

func TestApprovalTimesOutAfter24h(t *testing.T) {
	env, _, _ := newEnv(t, ModeV1)
	env.ExecuteWorkflow(WorkflowName, input("T-timeout", "US-ACME-001", 80_000_00))
	require.Error(t, env.GetWorkflowError()) // virtual clock skips the 24h timer instantly
	require.Equal(t, "REJECTED", result(t, env).Stage)
}
