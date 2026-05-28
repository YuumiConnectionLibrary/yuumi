package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"time"

	yuumi "github.com/YuumiConnectionLibrary/yuumi"
)

const (
	pipeName       = "my-service"
	connectTimeout = 10 * time.Second
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: go run ./examples/go_client <path-to-cpp-server-binary>")
		os.Exit(1)
	}

	runner := &yuumi.Runner{
		BinaryPath: os.Args[1],
		PipeName:   pipeName,
	}

	if err := runner.Start(context.Background()); err != nil {
		fmt.Fprintf(os.Stderr, "runner start failed: %v\n", err)
		os.Exit(1)
	}

	client, err := connectWithRetry(pipeName, connectTimeout)
	if err != nil {
		_ = runner.Stop()
		fmt.Fprintf(os.Stderr, "connect failed: %v\n", err)
		os.Exit(1)
	}

	client.OnMessage(func(data map[string]interface{}, ch yuumi.Channel) {
		fmt.Printf("channel=%d payload=%v\n", ch, data)
	})

	ctx, stopSignal := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stopSignal()

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	var shutdownOnce sync.Once
	shutdown := func() {
		shutdownOnce.Do(func() {
			if err := runner.Stop(); err != nil {
				fmt.Fprintf(os.Stderr, "runner stop failed: %v\n", err)
			}
			if err := client.Close(); err != nil {
				fmt.Fprintf(os.Stderr, "client close failed: %v\n", err)
			}
		})
	}
	defer shutdown()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := client.Send(map[string]interface{}{"action": "ping"}, yuumi.ChannelCommand); err != nil {
				fmt.Fprintf(os.Stderr, "send ping failed: %v\n", err)
				return
			}
		}
	}
}

func connectWithRetry(name string, timeout time.Duration) (*yuumi.Client, error) {
	deadline := time.Now().Add(timeout)
	var lastErr error

	for {
		client, err := yuumi.Connect(name)
		if err == nil {
			return client, nil
		}

		lastErr = err
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("unable to connect to %q before timeout: %w", name, lastErr)
		}

		time.Sleep(200 * time.Millisecond)
	}
}
