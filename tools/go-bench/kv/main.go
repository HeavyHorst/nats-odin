package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := must(nats.Connect("nats://" + os.Args[1]))
	defer c.Close()
	js := must(jetstream.New(c))
	switch os.Args[2] {
	case "setup":
		must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "TINY_GO", MaxValueSize: 1}))
		must(js.CreateStream(ctx, jetstream.StreamConfig{
			Name: "KV_TRANSFORMED", Subjects: []string{"$KV.TRANSFORMED.>"},
			MaxMsgsPerSubject: 1, MaxMsgSize: 1024, AllowRollup: true,
			SubjectTransform: &jetstream.SubjectTransformConfig{
				Source: "$KV.TRANSFORMED.original", Destination: "$KV.TRANSFORMED.renamed",
			},
		}))
		kv := must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "GO_KV", History: 4}))
		stream := must(js.Stream(ctx, "KV_GO_KV"))
		cfg := stream.CachedInfo().Config
		cfg.ConsumerLimits.InactiveThreshold = 10 * time.Second
		must(js.UpdateStream(ctx, cfg))
		if rev := must(kv.Put(ctx, "from.go", []byte{0, 255, 13, 10})); rev != 1 {
			log.Fatalf("Go put revision: %d", rev)
		}
		must(kv.Put(ctx, "large", make([]byte, 600*1024)))
		if err := kv.Delete(ctx, "deleted"); err != nil {
			log.Fatal(err)
		}
		storeMalformedHeaders(os.Args[1])
	case "exchange":
		g := must(js.KeyValue(ctx, "GO_KV"))
		entry := must(g.Get(ctx, "from.go"))
		if len(entry.Value()) != 0 || entry.Revision() != 6 {
			log.Fatalf("Odin update: %q at revision %d", entry.Value(), entry.Revision())
		}
		scan := must(js.Stream(ctx, "KV_SCAN"))
		if n := scan.CachedInfo().State.Consumers; n != 0 {
			log.Fatalf("Odin left %d consumers in the scan bucket after completion and stop", n)
		}
		o := must(js.KeyValue(ctx, "ODIN_KV"))
		watch := must(o.WatchAll(ctx))
		defer watch.Stop()
		want := map[string]jetstream.KeyValueOp{
			"persist": jetstream.KeyValuePut, "delete-for-go": jetstream.KeyValueDelete, "purge-for-go": jetstream.KeyValuePurge,
		}
	watchSnapshot:
		for {
			select {
			case update, open := <-watch.Updates():
				if !open {
					log.Fatal("Go watcher closed before catch-up")
				}
				if update == nil {
					break watchSnapshot
				}
				if op, found := want[update.Key()]; found {
					if update.Operation() != op {
						log.Fatalf("Go watcher saw %q as %v, want %v", update.Key(), update.Operation(), op)
					}
					delete(want, update.Key())
				}
			case <-ctx.Done():
				log.Fatal(ctx.Err())
			}
		}
		if len(want) != 0 {
			log.Fatalf("Go watcher missed Odin changes: %v", want)
		}
		entry = must(o.Get(ctx, "persist"))
		if !bytes.Equal(entry.Value(), []byte{10, 0, 255}) {
			log.Fatalf("Odin put: %v", entry.Value())
		}
		must(o.Update(ctx, "persist", []byte("updated by Go"), entry.Revision()))
		for _, key := range []string{"delete-for-go", "purge-for-go"} {
			if _, err := o.Get(ctx, key); !errors.Is(err, jetstream.ErrKeyNotFound) {
				log.Fatalf("Odin tombstone %q: %v", key, err)
			}
		}
		if err := o.Delete(ctx, "go-delete"); err != nil {
			log.Fatal(err)
		}
		if err := o.Purge(ctx, "go-purge"); err != nil {
			log.Fatal(err)
		}
		fmt.Println("PASS: nats.go opened, watched, read and updated Odin KV and observed Odin tombstones")
	default:
		log.Fatal("unknown probe mode")
	}
}

// Publish raw header blocks because nats.go's header encoder normalizes them.
func storeMalformedHeaders(endpoint string) {
	c := must(net.DialTimeout("tcp", endpoint, time.Second))
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		log.Fatal(err)
	}
	r := bufio.NewReader(c)
	if line := must(r.ReadString('\n')); !strings.HasPrefix(line, "INFO ") {
		log.Fatalf("expected INFO, got %q", line)
	}
	must(fmt.Fprint(c, "CONNECT {\"headers\":true,\"verbose\":false}\r\nSUB _fixture 1\r\n"))
	for i, tail := range []string{"malformed\r\n", "\r\nAfter-Blank: field\r\n"} {
		seq := i + 4
		hdr := fmt.Sprintf("NATS/1.0\r\nNats-Stream: KV_GO_KV\r\nNats-Subject: $KV.GO_KV.from.go\r\nNats-Sequence: %d\r\nNats-Time-Stamp: 2026-01-01T00:00:00Z\r\n%s\r\n", seq, tail)
		must(fmt.Fprintf(c, "HPUB $KV.GO_KV.malformed.%d _fixture %d %d\r\n%sX\r\n", i, len(hdr), len(hdr)+1, hdr))
		if line := must(r.ReadString('\n')); !strings.HasPrefix(line, "MSG _fixture 1 ") {
			log.Fatalf("expected PubAck, got %q", line)
		}
		ack := must(r.ReadString('\n'))
		var result jetstream.PubAck
		if err := json.Unmarshal([]byte(ack), &result); err != nil || result.Stream != "KV_GO_KV" || result.Sequence != uint64(seq) {
			log.Fatalf("unexpected PubAck: %s", ack)
		}
	}
}

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
}
