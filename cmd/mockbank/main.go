package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"temporal-lab/internal/mockbank"
)

func main() {
	addr := flag.String("addr", ":8099", "listen address")
	slow := flag.Duration("slow", 6*time.Second, "delay for SLOW-* beneficiaries")
	flag.Parse()
	s := mockbank.New(log.New(os.Stdout, "mockbank ", log.LstdFlags|log.Lmicroseconds))
	s.SlowDelay = *slow
	log.Printf("mock bank listening on %s", *addr)
	log.Fatal(http.ListenAndServe(*addr, s.Handler()))
}
