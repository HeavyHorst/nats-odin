package main

import (
	"bufio"
	"bytes"
	"context"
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
		o := must(js.KeyValue(ctx, "ODIN_KV"))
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
		fmt.Println("PASS: nats.go opened, read and updated Odin KV and observed Odin tombstones")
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
		if ack := must(r.ReadString('\n')); strings.TrimSpace(ack) != fmt.Sprintf(`{"stream":"KV_GO_KV","seq":%d}`, seq) {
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
