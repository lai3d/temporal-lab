// Package determinism holds deliberately broken and fixed workflows to show
// why workflow code must be deterministic.
//
// A worker rebuilds workflow state by REPLAYING event history through the
// workflow code. Every command the code emits during replay (schedule
// activity, start timer, ...) must match the recorded event, in order.
// Anything that can differ between the original run and a replay breaks that:
// time.Now, rand, map iteration order, goroutines, direct I/O.
package determinism

import (
	"context"
	"math/rand"
	"time"

	"go.temporal.io/sdk/workflow"
)

const TaskQueue = "determinism-demo"

func StepA(ctx context.Context) (string, error) { return "A", nil }
func StepB(ctx context.Context) (string, error) { return "B", nil }

func opts(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
}

func pick(ctx workflow.Context, a bool) (string, error) {
	var out string
	fn := StepB
	if a {
		fn = StepA
	}
	err := workflow.ExecuteActivity(opts(ctx), fn).Get(ctx, &out)
	return out, err
}

// BAD: branch on math/rand. On replay rand gives a new value, so ~50% of
// replays schedule a different activity than the history recorded.
func RandWorkflow(ctx workflow.Context) (string, error) {
	return pick(ctx, rand.Intn(2) == 0)
}

// BAD: branch on wall-clock time. On replay time.Now() is "now", not the
// time of the original run.
func WallClockWorkflow(ctx workflow.Context) (string, error) {
	return pick(ctx, time.Now().UnixNano()/1000%2 == 0)
}

// GOOD: the random value is produced once and recorded in history as a
// SideEffect marker; replays read it back instead of re-rolling.
func SideEffectWorkflow(ctx workflow.Context) (string, error) {
	var a bool
	_ = workflow.SideEffect(ctx, func(workflow.Context) interface{} { return rand.Intn(2) == 0 }).Get(&a)
	return pick(ctx, a)
}

// GOOD: workflow.Now returns the time of the current workflow task from
// history, identical on every replay.
func WorkflowClockWorkflow(ctx workflow.Context) (string, error) {
	return pick(ctx, workflow.Now(ctx).UnixNano()/1000%2 == 0)
}
