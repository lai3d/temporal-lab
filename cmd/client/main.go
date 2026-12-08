// client: start a transfer, send approval, query status.
//
//	client start -id T1 -to US-ACME-1 -amount 100000          (amount in minor units)
//	client approve -id T1 [-reject]
//	client status -id T1
//	client wait -id T1
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"

	"go.temporal.io/sdk/client"

	"temporal-lab/internal/transfer"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: client start|approve|status|wait [flags]")
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	id := fs.String("id", "", "transfer id (also the workflow id)")
	from := fs.String("from", "SG-OPS-001", "source account")
	to := fs.String("to", "US-ACME-001", "beneficiary account (prefix FLAKY-/CLOSED-/SLOW- injects failures)")
	amount := fs.Int64("amount", 100_000, "amount in minor units")
	src := fs.String("src", "SGD", "source currency")
	dst := fs.String("dst", "USD", "target currency")
	reject := fs.Bool("reject", false, "reject instead of approve")
	approver := fs.String("approver", "ops-lead@example.com", "approver identity")
	wait := fs.Bool("wait", true, "start: wait for result")
	_ = fs.Parse(os.Args[2:])
	if *id == "" {
		log.Fatal("-id required")
	}

	c, err := client.Dial(client.Options{})
	if err != nil {
		log.Fatalln("dial:", err)
	}
	defer c.Close()
	ctx := context.Background()

	switch cmd {
	case "start":
		in := transfer.TransferInput{TransferID: *id, FromAccount: *from, Beneficiary: *to,
			Amount: *amount, SourceCurrency: *src, TargetCurrency: *dst}
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:        *id, // workflow id == business id: a duplicate start is rejected
			TaskQueue: transfer.TaskQueue,
		}, transfer.WorkflowName, in)
		if err != nil {
			log.Fatalln("start:", err)
		}
		fmt.Printf("started workflow id=%s run=%s\n", run.GetID(), run.GetRunID())
		if *wait {
			printResult(run.Get(ctx, new(transfer.TransferStatus)), c, *id)
		}
	case "wait":
		printResult(c.GetWorkflow(ctx, *id, "").Get(ctx, new(transfer.TransferStatus)), c, *id)
	case "approve":
		sig := transfer.ApprovalSignal{Approved: !*reject, Approver: *approver}
		if err := c.SignalWorkflow(ctx, *id, "", transfer.SignalApproval, sig); err != nil {
			log.Fatalln("signal:", err)
		}
		fmt.Printf("sent approval signal: %+v\n", sig)
	case "status":
		printStatus(c, *id)
	default:
		log.Fatalf("unknown command %q", cmd)
	}
}

func printResult(err error, c client.Client, id string) {
	if err != nil {
		fmt.Println("workflow result: FAILED:", err)
	} else {
		fmt.Println("workflow result: OK")
	}
	printStatus(c, id)
}

func printStatus(c client.Client, id string) {
	v, err := c.QueryWorkflow(context.Background(), id, "", transfer.QueryStatus)
	if err != nil {
		log.Fatalln("query:", err)
	}
	var st transfer.TransferStatus
	if err := v.Get(&st); err != nil {
		log.Fatalln(err)
	}
	b, _ := json.MarshalIndent(st, "", "  ")
	fmt.Println("status query:", string(b))
}
