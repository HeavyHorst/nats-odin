// Exercise the same durable with the upstream Go client between Odin probes.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := must(nats.Connect("nats://"+os.Args[1], nats.Timeout(5*time.Second)))
	defer c.Close()
	js := must(jetstream.New(c))
	consumer := must(js.Consumer(ctx, "ODIN", "DURABLE"))
	msg := must(consumer.Next(jetstream.FetchContext(ctx)))
	if string(msg.Data()) != "from odin" || msg.Subject() != "jet.odin" {
		log.Fatalf("unexpected Odin message: %q on %s", msg.Data(), msg.Subject())
	}
	if err := msg.DoubleAck(ctx); err != nil {
		log.Fatal(err)
	}
	if ack := must(js.Publish(ctx, "jet.odin", []byte("from go"))); ack.Stream != "ODIN" || ack.Sequence != 7 {
		log.Fatalf("unexpected Go PubAck: %+v", ack)
	}
	fmt.Println("PASS: Go consumed and acknowledged Odin publish; Go publish stored on the same stream")
}

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
}
