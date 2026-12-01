// Reference probe for JetStream routes, using the upstream Go client.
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

func must[T any](v T, err error) T {
	check(err)
	return v
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	origin := must(nats.Connect(os.Args[1]))
	defer origin.Close()
	client := must(nats.Connect(os.Args[2], nats.CustomInboxPrefix("routeInbox")))
	defer client.Close()
	owner := must(jetstream.New(origin))
	var routed jetstream.JetStream
	if os.Args[3] == "domain" {
		routed = must(jetstream.NewWithDomain(client, os.Args[4]))
	} else {
		routed = must(jetstream.NewWithAPIPrefix(client, os.Args[4]))
	}
	must(routed.AccountInfo(ctx))
	s := must(owner.CreateStream(ctx, jetstream.StreamConfig{Name: "ROUTE", Subjects: []string{"route.data"}, Storage: jetstream.MemoryStorage}))
	defer func() { check(owner.DeleteStream(ctx, "ROUTE")) }()
	must(s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "reader"}))
	must(owner.Publish(ctx, "route.data", []byte("origin")))
	r := must(routed.Consumer(ctx, "ROUTE", "reader"))
	m := must(r.Next(jetstream.FetchMaxWait(2 * time.Second)))
	if string(m.Data()) != "origin" {
		log.Fatalf("wrong pull payload: %q", m.Data())
	}
	check(m.DoubleAck(ctx))
	bucket := must(owner.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "Route", Storage: jetstream.MemoryStorage}))
	defer func() { check(owner.DeleteKeyValue(ctx, "Route")) }()
	kv := must(routed.KeyValue(ctx, "Route"))
	must(kv.Put(ctx, "answer", []byte("routed")))
	for _, b := range []jetstream.KeyValue{bucket, kv} {
		if got := must(b.Get(ctx, "answer")); string(got.Value()) != "routed" || got.Revision() != 1 {
			log.Fatalf("wrong KV value: %q at %d", got.Value(), got.Revision())
		}
	}
	w := must(kv.WatchAll(ctx))
	defer func() { check(w.Stop()) }()
	select {
	case e := <-w.Updates():
		if e == nil || e.Key() != "answer" || string(e.Value()) != "routed" {
			log.Fatalf("wrong watch entry: %v", e)
		}
	case <-ctx.Done():
		log.Fatal("watch deadline")
	}
	fmt.Println("PASS: Go reference", os.Args[3], "INFO, pull/ACK, and KV write/read/watch")
}
