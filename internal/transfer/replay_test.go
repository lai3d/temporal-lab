package transfer

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// Replay tests: histories recorded from the real dev server (see README demo
// 5b) are replayed against each code version. This is the CI gate that
// catches non-backward-compatible workflow changes before deploy.
func replay(t *testing.T, mode Mode, file string) error {
	r := worker.NewWorkflowReplayer()
	r.RegisterWorkflowWithOptions(NewWorkflow(mode), workflow.RegisterOptions{Name: WorkflowName})
	return r.ReplayWorkflowHistoryFromJSONFile(nil, file)
}

func TestReplay_V0History(t *testing.T) {
	const h = "testdata/v0_awaiting_approval.json" // recorded with v0 code, waiting on approval
	require.NoError(t, replay(t, ModeV0, h), "same code must replay")
	require.Error(t, replay(t, ModeV1Unsafe, h), "adding an activity without GetVersion must be caught")
	require.NoError(t, replay(t, ModeV1, h), "GetVersion keeps old histories on the old path")
}

func TestReplay_V1History(t *testing.T) {
	const h = "testdata/v1_with_marker.json" // recorded with v1 code (has version marker)
	require.NoError(t, replay(t, ModeV1, h))
	require.Error(t, replay(t, ModeV0, h), "rolling back to v0 while v1 workflows are open is unsafe")
}
