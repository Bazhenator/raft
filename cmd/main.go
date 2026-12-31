package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	f := mustParseFlags()
	cluster, ids := mustInitCluster(f)
	apps := mustInitApps(cluster, ids, f)
	printBanner(cluster, ids, f)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	for _, a := range apps {
		a.node.Start()
		a.client.KeepConnected(ctx, a.peers, peerCheckInterval)
	}
	<-ctx.Done()

	fmt.Println("\nraft stopped...")
	shutdown(apps)
}

func shutdown(apps []app) {
	for _, a := range apps {
		a.node.Stop()
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	for _, a := range apps {
		_ = a.server.Shutdown(ctx)
	}
}
