package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"time"

	yuumi "github.com/YuumiConnectionLibrary/yuumi"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: go run ./examples/go_client <endpoint-name> <token>")
		os.Exit(1)
	}

	client, err := yuumi.NewClient(yuumi.Config{
		EndpointName: os.Args[1],
		Token:        yuumi.Token(os.Args[2]),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "configure listener: %v\n", err)
		os.Exit(1)
	}
	client.OnConnected(func(session yuumi.SessionView) {
		fmt.Printf("connected session=%s epoch=%d\n", session.SessionID, session.Epoch)
	})
	client.OnDisconnected(func(event yuumi.DisconnectEvent) {
		fmt.Printf("disconnected session=%s epoch=%d reason=%s\n", event.Session.SessionID, event.Session.Epoch, event.Reason)
	})
	client.OnError(func(err error) {
		fmt.Fprintf(os.Stderr, "client error: %v\n", err)
	})
	if err := client.Open(); err != nil {
		fmt.Fprintf(os.Stderr, "open listener: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if _, err := client.WaitConnected(ctx); err != nil {
		if ctx.Err() == nil {
			fmt.Fprintf(os.Stderr, "wait for engine: %v\n", err)
		}
		return
	}

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case message, ok := <-client.Messages():
			if !ok {
				return
			}
			fmt.Printf("epoch=%d channel=%d payload=%v\n", message.Epoch, message.Channel, message.Data)
		case <-ticker.C:
			if _, connected := client.Session(); !connected {
				continue
			}
			if err := client.Send(map[string]any{"action": "ping"}, yuumi.ChannelCommand); err != nil {
				fmt.Fprintf(os.Stderr, "send failed: %v\n", err)
			}
		}
	}
}

/*
 * examples/go_client/main.go: Minimal Go listener using the frozen Client API.
 * - Opens the protected endpoint before waiting for an application-started engine dialer.
 * - Keeps token handoff, process launch, restart, and shutdown policy outside the library.
 * - Observes replacement sessions through immutable views and epoch-tagged messages.
 */
