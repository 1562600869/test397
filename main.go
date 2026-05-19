package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"distributed-scheduler/internal/scheduler"
	"distributed-scheduler/internal/server"
	"distributed-scheduler/internal/store"
)

func main() {
	addr := ":8080"
	if len(os.Args) > 1 {
		addr = os.Args[1]
	}

	st := store.New()
	sch := scheduler.New(st)
	srv := server.New(st, sch)

	sch.Start()
	defer sch.Stop()

	httpSrv := &http.Server{
		Addr:    addr,
		Handler: srv,
	}

	go func() {
		log.Printf("Distributed task scheduler starting on %s", addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("Shutting down...")
	httpSrv.Close()
}
