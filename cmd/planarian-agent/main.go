// planarian-agent runs in every machine that has a shard, as a guest service
// of Virtax. Init starts it with the path of its socket as the last argument.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"planarian/internal/agent"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if len(os.Args) < 2 {
		log.Error("init names the socket as the last argument")
		os.Exit(2)
	}
	// Its heap is a few buffers a client. Collecting it four times less often
	// costs a few MiB and leaves the processor to the server.
	debug.SetGCPercent(400)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	a := agent.New(log, agent.VirtaxMoments())
	defer a.Close()
	go func() {
		if err := a.ServerEnded(); ctx.Err() == nil {
			log.Error("the server ended, so the agent begins again", "error", err)
			os.Exit(1)
		}
	}()
	if err := (&agent.Guest{Agent: a}).Serve(ctx, os.Args[len(os.Args)-1]); err != nil && ctx.Err() == nil {
		log.Error("the agent ends", "error", err)
		os.Exit(1)
	}
}
