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
	case "parity-setup":
		// Go's defaults leave both broker limits uncapped; Odin's default
		// max value size is bounded, so use a Go-created bucket for this case.
		must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "PARITY_UNCAPPED"}))
		kv := must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
			Bucket: "PARITY_GO", Storage: jetstream.MemoryStorage, History: 4,
			MaxBytes: 65536, MaxValueSize: 1024, TTL: time.Minute,
			LimitMarkerTTL: 2 * time.Second, Metadata: map[string]string{"owner": "Go"},
		}))
		must(kv.Put(ctx, "old", []byte{1}))
		must(kv.Put(ctx, "dead", []byte{2}))
		must(kv.Put(ctx, "old", []byte{3}))
		if err := kv.Delete(ctx, "dead"); err != nil {
			log.Fatal(err)
		}
		must(kv.Create(ctx, "new", []byte{5}, jetstream.KeyTTL(60500*time.Millisecond)))
		// Verify the pinned Go implementation, not just an inferred policy.
		for _, opt := range []jetstream.WatchOpt{jetstream.IncludeHistory(), jetstream.UpdatesOnly()} {
			w := must(kv.WatchAll(ctx, opt, jetstream.ResumeFromRevision(3)))
			for _, revision := range []uint64{3, 4, 5} {
				select {
				case e := <-w.Updates():
					if e == nil || e.Revision() != revision {
						log.Fatalf("Go combined resume: got %v, want revision %d", e, revision)
					}
				case <-ctx.Done():
					log.Fatal(ctx.Err())
				}
			}
			if err := w.Stop(); err != nil {
				log.Fatal(err)
			}
		}
		for _, floor := range []uint64{0, 3, 4, 6} {
			list := must(kv.ListKeys(ctx, jetstream.IncludeHistory(), jetstream.ResumeFromRevision(floor)))
			got := make(map[string]bool)
			for key := range list.Keys() {
				got[key] = true
			}
			want := 3
			if floor == 3 {
				want = 2
			}
			if floor == 4 {
				want = 1
			}
			if floor == 6 {
				want = 0
			}
			if len(got) != want || floor == 0 && !got["dead"] || floor == 3 && !got["old"] || floor <= 4 && !got["new"] {
				log.Fatalf("Go historical keys from %d: %v", floor, got)
			}
		}
		fmt.Println("PASS: nats.go combined watch policies, historical/resumed key listing and fractional TTL fixture")
	case "parity-verify":
		kv := must(js.KeyValue(ctx, "PARITY_ODIN"))
		s := must(kv.Status(ctx))
		cfg := s.(*jetstream.KeyValueBucketStatus).StreamInfo().Config
		if cfg.Storage != jetstream.FileStorage || cfg.MaxBytes != 131072 || cfg.MaxMsgSize != 2048 ||
			s.History() != 4 || s.TTL() != time.Minute || s.LimitMarkerTTL() != 2*time.Second ||
			!s.IsCompressed() || s.Metadata()["owner"] != "Odin" || s.Values() != 3 || s.Bytes() == 0 {
			log.Fatalf("Odin config/status: %+v", cfg)
		}
		stream := must(js.Stream(ctx, "KV_PARITY_ODIN"))
		timed := must(stream.GetMsg(ctx, 3))
		if ttl := must(time.ParseDuration(timed.Header.Get("Nats-TTL"))); ttl != 60500*time.Millisecond {
			log.Fatalf("Odin TTL header changed duration: %s", ttl)
		}
		if e := must(kv.Get(ctx, "timed")); !bytes.Equal(e.Value(), []byte{9}) {
			log.Fatalf("Odin fractional-TTL value: %v", e.Value())
		}
		if _, err := kv.Update(ctx, "cas-zero", []byte{10}, 0); !errors.Is(err, jetstream.ErrKeyExists) {
			log.Fatalf("Go Update(0) accepted an existing tombstone: %v", err)
		}
		g := must(js.KeyValue(ctx, "PARITY_GO"))
		gs := must(g.Status(ctx))
		gc := gs.(*jetstream.KeyValueBucketStatus).StreamInfo().Config
		if gc.Storage != jetstream.MemoryStorage || gc.MaxBytes != 32768 || gc.MaxMsgSize != 1536 ||
			gs.History() != 3 || gs.TTL() != time.Minute || gs.LimitMarkerTTL() != 2*time.Second || gs.Metadata()["owner"] != "Go" {
			log.Fatalf("Odin update of Go config: %+v", gc)
		}
		fmt.Println("PASS: nats.go verified Odin config/status, TTL wire duration, CAS-zero and Go bucket update")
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
