package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

const count = 1025 // Both the 1024-name and 256-detail windows must paginate.

func expect(value string, prefix string, i int) {
	if want := fmt.Sprintf("%s%04d", prefix, i); value != want {
		panic(fmt.Sprintf("index %d: got %q, want %q", i, value, want))
	}
}

func checkCount(n int) {
	if n != count {
		panic(fmt.Sprintf("got %d rows, want %d", n, count))
	}
}

func main() {
	nc, err := nats.Connect(os.Args[1])
	must(err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(err)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	// The first 256 descriptions fill a detail page and exercise >1 MiB.
	wide := strings.Repeat("d", 4096)
	for i := 0; i < count; i++ {
		cfg := jetstream.StreamConfig{Name: fmt.Sprintf("ML%04d", i), Subjects: []string{fmt.Sprintf("ml.s%d", i)}, Storage: jetstream.MemoryStorage}
		if i < 256 {
			cfg.Description = wide
		}
		_, err := js.CreateStream(ctx, cfg)
		must(err)
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "CONSUMERS", Subjects: []string{"consumers"}, Storage: jetstream.MemoryStorage, MaxConsumers: count})
	must(err)
	for i := 0; i < count; i++ {
		cfg := jetstream.ConsumerConfig{Durable: fmt.Sprintf("MC%04d", i), AckPolicy: jetstream.AckExplicitPolicy, MemoryStorage: true}
		if i < 256 {
			cfg.Description = wide
		}
		_, err := stream.CreateConsumer(ctx, cfg)
		must(err)
	}
	for _, request := range []struct{ endpoint, payload string }{
		{"STREAM.NAMES", `{"subject":"ml.>"}`}, {"STREAM.LIST", `{"subject":"ml.>"}`},
		{"CONSUMER.NAMES.CONSUMERS", `{}`}, {"CONSUMER.LIST.CONSUMERS", `{}`},
	} {
		msg, err := nc.Request("$JS.API."+request.endpoint, []byte(request.payload), 5*time.Second)
		must(err)
		var page struct{ Total, Limit int }
		must(json.Unmarshal(msg.Data, &page))
		checkCount(page.Total)
		fmt.Printf("%s: first page limit=%d size=%d bytes\n", request.endpoint, page.Limit, len(msg.Data))
		if strings.Contains(request.endpoint, ".LIST") && (len(msg.Data) <= 1<<20 || len(msg.Data) > 4<<20) {
			panic("detail page did not exercise the selective reply allowance")
		}
	}
	opts := jetstream.WithStreamListSubject("ml.>")
	sn := js.StreamNames(ctx, opts)
	i := 0
	for name := range sn.Name() {
		expect(name, "ML", i)
		i++
	}
	must(sn.Err())
	checkCount(i)
	sl := js.ListStreams(ctx, opts)
	i = 0
	for info := range sl.Info() {
		expect(info.Config.Name, "ML", i)
		if i < 256 && info.Config.Description != wide {
			panic("stream description mismatch")
		}
		i++
	}
	must(sl.Err())
	checkCount(i)
	cn := stream.ConsumerNames(ctx)
	i = 0
	for name := range cn.Name() {
		expect(name, "MC", i)
		i++
	}
	must(cn.Err())
	checkCount(i)
	cl := stream.ListConsumers(ctx)
	i = 0
	for info := range cl.Info() {
		expect(info.Name, "MC", i)
		if info.Stream != "CONSUMERS" || i < 256 && info.Config.Description != wide {
			panic("consumer detail mismatch")
		}
		i++
	}
	must(cl.Err())
	checkCount(i)
	fmt.Println("Go v1.47.0 traversal: all four lists matched 1025 ordered entries")
}
