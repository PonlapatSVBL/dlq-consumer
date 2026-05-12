package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/joho/godotenv"
)

func main() {
	_ = godotenv.Load()

	conn := strings.TrimSpace(os.Getenv("SERVICEBUS_CONNECTION_STRING"))
	if conn == "" {
		log.Fatal("SERVICEBUS_CONNECTION_STRING is required")
	}

	queue := strings.TrimSpace(os.Getenv("SERVICEBUS_QUEUE_NAME"))
	topic := strings.TrimSpace(os.Getenv("SERVICEBUS_TOPIC_NAME"))
	sub := strings.TrimSpace(os.Getenv("SERVICEBUS_SUBSCRIPTION_NAME"))

	batchSize := getenvInt("BATCH_SIZE", 100)
	if batchSize < 1 {
		batchSize = 1
	}
	if batchSize > 2048 {
		batchSize = 2048
	}

	idleWait := getenvDuration("IDLE_MAX_WAIT", 5*time.Second)
	idleRounds := getenvInt("IDLE_ROUNDS", 3)
	if idleRounds < 1 {
		idleRounds = 1
	}
	idleGap := getenvDuration("IDLE_GAP", 200*time.Millisecond)

	// ReceiveAndDelete: broker removes each message when it is delivered (no CompleteMessage).
	opts := &azservicebus.ReceiverOptions{
		SubQueue:    azservicebus.SubQueueDeadLetter,
		ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete,
	}

	client, err := azservicebus.NewClientFromConnectionString(conn, nil)
	if err != nil {
		log.Fatalf("client: %v", err)
	}
	defer client.Close(context.Background())

	ctx := context.Background()
	var total atomic.Uint64

	switch {
	case queue != "" && topic == "" && sub == "":
		log.Printf("draining DLQ for queue %q (batch=%d idle=%v rounds=%d)", queue, batchSize, idleWait, idleRounds)
		rx, err := client.NewReceiverForQueue(queue, opts)
		if err != nil {
			log.Fatalf("receiver: %v", err)
		}
		if err := drainUntilEmpty(ctx, rx, batchSize, idleWait, idleRounds, idleGap, &total); err != nil {
			log.Fatal(err)
		}
	case topic != "" && sub != "" && queue == "":
		log.Printf("draining DLQ for topic %q subscription %q (batch=%d idle=%v rounds=%d)", topic, sub, batchSize, idleWait, idleRounds)
		rx, err := client.NewReceiverForSubscription(topic, sub, opts)
		if err != nil {
			log.Fatalf("receiver: %v", err)
		}
		if err := drainUntilEmpty(ctx, rx, batchSize, idleWait, idleRounds, idleGap, &total); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatal("set SERVICEBUS_QUEUE_NAME alone, or SERVICEBUS_TOPIC_NAME + SERVICEBUS_SUBSCRIPTION_NAME (not both queue and topic)")
	}

	log.Printf("done: removed %d dead-letter message(s)", total.Load())
}

// drainUntilEmpty keeps receiving until several consecutive "no message before idle deadline"
// attempts happen. Do not treat plain context.Canceled as empty — the SDK uses it for link/batch
// reasons while messages can still remain.
func drainUntilEmpty(
	ctx context.Context,
	rx *azservicebus.Receiver,
	batchSize int,
	idleMax time.Duration,
	idleRounds int,
	idleGap time.Duration,
	total *atomic.Uint64,
) error {
	defer func() { _ = rx.Close(ctx) }()

	recvOpts := &azservicebus.ReceiveMessagesOptions{
		TimeAfterFirstMessage: 20 * time.Millisecond,
	}

	idleStreak := 0

	for {
		recvCtx, cancel := context.WithTimeout(ctx, idleMax)
		msgs, err := rx.ReceiveMessages(recvCtx, batchSize, recvOpts)
		// Must read before cancel(): cancel() makes Err() Canceled and hides deadline.
		waitTimedOut := recvCtx.Err() != nil && errors.Is(recvCtx.Err(), context.DeadlineExceeded)
		cancel()

		switch {
		case err == nil && len(msgs) > 0:
			idleStreak = 0
			n := total.Add(uint64(len(msgs)))
			before := n - uint64(len(msgs))
			if n >= 5000 && n/5000 > before/5000 {
				log.Printf("… %d messages removed", n)
			}
		case err == nil && len(msgs) == 0:
			// Rare SDK path when no cancel classified; treat as possible idle, not success.
			idleStreak++
			if idleStreak >= idleRounds {
				return nil
			}
			time.Sleep(idleGap)
		default: // err != nil
			// Only "waited full idle window with no first message" counts as empty-DLQ signal.
			if waitTimedOut || errors.Is(err, context.DeadlineExceeded) {
				idleStreak++
				if idleStreak >= idleRounds {
					return nil
				}
				time.Sleep(idleGap)
				continue
			}
			return fmt.Errorf("receive: %w", err)
		}
	}
}

func getenvInt(key string, def int) int {
	s := strings.TrimSpace(os.Getenv(key))
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return n
}

func getenvDuration(key string, def time.Duration) time.Duration {
	s := strings.TrimSpace(os.Getenv(key))
	if s == "" {
		return def
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return def
	}
	return d
}
