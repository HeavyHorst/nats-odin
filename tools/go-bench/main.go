package main

import (
	"bytes"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	batch    = 256
	messages = 102_400
	rounds   = 5
	subject  = "bench.odin"
	timeout  = 5 * time.Second
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: go-bench HOST:PORT")
	}
	connection, err := nats.Connect("nats://"+os.Args[1], nats.NoReconnect(), nats.Timeout(timeout))
	check(err)
	defer connection.Close()

	for _, size := range []int{64, 1024} {
		payload := bytes.Repeat([]byte{0xA5}, size)
		done := make(chan struct{}, 1)
		received := 0 // Only the subscription's callback accesses this counter.
		subscription, err := connection.Subscribe(subject, func(message *nats.Msg) {
			if len(message.Data) != size || message.Data[0] != 0xA5 {
				log.Fatal("unexpected payload")
			}
			received++
			if received == batch {
				received = 0
				done <- struct{}{}
			}
		})
		check(err)
		check(connection.FlushTimeout(timeout))
		measureBatch := func() {
			for range batch {
				check(connection.Publish(subject, payload))
			}
			check(connection.FlushTimeout(timeout))
			select {
			case <-done:
			default:
				// Go dispatches subscription callbacks on a separate goroutine.
				select {
				case <-done:
				case <-time.After(timeout):
					log.Fatal("subscriber did not receive a complete batch")
				}
			}
		}
		measureBatch()
		for range rounds {
			start := time.Now()
			for range messages / batch {
				measureBatch()
			}
			seconds := time.Since(start).Seconds()
			fmt.Printf("go,%d,%.0f,%.3f\n", size, messages/seconds, 1e6*seconds/(messages/batch))
		}
		check(subscription.Unsubscribe())
		check(connection.FlushTimeout(timeout))
	}
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
