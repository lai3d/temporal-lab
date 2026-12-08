package main

import (
	"flag"
	"log"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"temporal-lab/internal/transfer"
)

func main() {
	mode := flag.String("mode", "v1", "workflow code version: v0 | v1-unsafe | v1")
	bank := flag.String("bank", "http://localhost:8099", "mock bank base URL")
	hostPort := flag.String("temporal", client.DefaultHostPort, "Temporal frontend host:port")
	flag.Parse()

	c, err := client.Dial(client.Options{HostPort: *hostPort})
	if err != nil {
		log.Fatalln("dial temporal:", err)
	}
	defer c.Close()

	w := worker.New(c, transfer.TaskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(transfer.NewWorkflow(transfer.Mode(*mode)),
		workflow.RegisterOptions{Name: transfer.WorkflowName})
	w.RegisterActivity(transfer.NewActivities(*bank))

	log.Printf("worker started: task queue=%s workflow code=%s", transfer.TaskQueue, *mode)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalln("worker:", err)
	}
}
