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

	client, err := yuumi.Connect(os.Args[1], yuumi.Token(os.Args[2]))
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect failed: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	client.OnError(func(err error) {
		fmt.Fprintf(os.Stderr, "client error: %v\n", err)
	})
	client.OnReconnect(func(sessionID string, epoch uint64) {
		fmt.Printf("reconnected session=%s epoch=%d\n", sessionID, epoch)
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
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
			fmt.Printf("channel=%d payload=%v\n", message.Channel, message.Data)
		case <-ticker.C:
			if err := client.Send(map[string]any{"action": "ping"}, yuumi.ChannelCommand); err != nil {
				fmt.Fprintf(os.Stderr, "send failed: %v\n", err)
				return
			}
		}
	}
}

/*
 * examples/go_client/main.go: Minimal Go shell using the prescribed Client API.
 * - Receives the application-owned endpoint name and token instead of inventing discovery policy.
 * - Consumes unsolicited traffic through Messages and sends fire-and-forget commands unchanged.
 * - Observes reconnect and error events without taking ownership of engine lifecycle.
 */
