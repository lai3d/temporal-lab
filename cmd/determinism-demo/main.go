// determinism-demo runs each workflow in internal/determinism once against a
// real Temporal server, downloads its event history, then replays that
// history N times through the same code with worker.WorkflowReplayer and
// counts nondeterminism failures.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"time"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"temporal-lab/internal/determinism"
)

type wf struct {
	name string
	fn   func(workflow.Context) (string, error)
}

var wfs = []wf{
	{"RandWorkflow", determinism.RandWorkflow},
	{"WallClockWorkflow", determinism.WallClockWorkflow},
	{"SideEffectWorkflow", determinism.SideEffectWorkflow},
	{"WorkflowClockWorkflow", determinism.WorkflowClockWorkflow},
}

var quiet = sdklog.NewStructuredLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

func main() {
	n := flag.Int("n", 50, "replays per workflow")
	flag.Parse()

	c, err := client.Dial(client.Options{Logger: quiet})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	w := worker.New(c, determinism.TaskQueue, worker.Options{})
	for _, x := range wfs {
		w.RegisterWorkflowWithOptions(x.fn, workflow.RegisterOptions{Name: x.name})
	}
	w.RegisterActivity(determinism.StepA)
	w.RegisterActivity(determinism.StepB)
	if err := w.Start(); err != nil {
		log.Fatal(err)
	}
	defer w.Stop()

	ctx := context.Background()
	fmt.Printf("%-22s %-10s %s\n", "workflow", "live run", fmt.Sprintf("replays failing (of %d)", *n))
	for _, x := range wfs {
		id := fmt.Sprintf("det-%s-%d", x.name, time.Now().UnixNano())
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: determinism.TaskQueue}, x.name)
		if err != nil {
			log.Fatal(err)
		}
		var out string
		if err := run.Get(ctx, &out); err != nil {
			log.Fatal(err)
		}

		hist := &historypb.History{}
		it := c.GetWorkflowHistory(ctx, id, run.GetRunID(), false, 0)
		for it.HasNext() {
			e, err := it.Next()
			if err != nil {
				log.Fatal(err)
			}
			hist.Events = append(hist.Events, e)
		}

		fails, firstErr := 0, ""
		for i := 0; i < *n; i++ {
			r := worker.NewWorkflowReplayer()
			r.RegisterWorkflowWithOptions(x.fn, workflow.RegisterOptions{Name: x.name})
			if err := r.ReplayWorkflowHistory(quiet, hist); err != nil {
				fails++
				if firstErr == "" {
					firstErr = err.Error()
				}
			}
		}
		fmt.Printf("%-22s step=%-5s %d\n", x.name, out, fails)
		if firstErr != "" {
			fmt.Printf("    first error: %.220s\n", firstErr)
		}
	}
}
