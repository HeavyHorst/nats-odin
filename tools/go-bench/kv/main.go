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
	case "topology-origin":
		for _, name := range []string{"REMOTE", "REMOTE_SOURCE", "REMOTE_MIRROR"} {
			kv := must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: name, Storage: jetstream.MemoryStorage, History: 4}))
			must(kv.Put(ctx, "seed", []byte{21}))
			must(kv.Put(ctx, "marker", []byte{22}))
			if err := kv.Delete(ctx, "marker"); err != nil {
				log.Fatal(err)
			}
		}
	case "topology-external-go":
		// In the account fixture REMOTE_SOURCE exercises Go's same-name
		// external source with no namespace transform on the wire.
		origin := jetstream.StreamSource{Name: "REMOTE_SOURCE"}
		if os.Args[3] == "account" {
			origin.External = &jetstream.ExternalStream{APIPrefix: "ORIGIN.API", DeliverPrefix: "deliver.kv"}
		} else {
			origin.Domain = "HUB"
		}
		must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "REMOTE_SOURCE", Storage: jetstream.MemoryStorage, Sources: []*jetstream.StreamSource{&origin}}))
		mirror := jetstream.StreamSource{Name: "REMOTE_MIRROR", Domain: origin.Domain, External: origin.External}
		must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "GO_EXTERNAL_MIRROR", Storage: jetstream.MemoryStorage, Mirror: &mirror}))
	case "topology-origin-verify":
		kv := must(js.KeyValue(ctx, "REMOTE"))
		if entry := must(kv.Get(ctx, "marker")); !bytes.Equal(entry.Value(), []byte{23}) || entry.Revision() != 4 {
			log.Fatalf("origin marker after Odin Create: %v", entry)
		}
		if entry := must(kv.Get(ctx, "chained")); !bytes.Equal(entry.Value(), []byte{26}) || entry.Revision() != 5 {
			log.Fatalf("origin after Odin chain write: %v", entry)
		}
		if _, err := kv.Get(ctx, "local"); !errors.Is(err, jetstream.ErrKeyNotFound) {
			log.Fatalf("source unexpectedly wrote back to origin: %v", err)
		}
		// The Odin process has completed the same-name source UPDATE. Seed a
		// new revision now so retained destination data cannot satisfy the check.
		remoteSource := must(js.KeyValue(ctx, "REMOTE_SOURCE"))
		must(remoteSource.Put(ctx, "after.update", []byte{27}))
		fmt.Println("PASS: Go verified Odin external mirror CAS and source-local writes")
	case "topology-target-verify":
		// Watch addresses this mirror specifically. Go Direct Get can be
		// answered by the transformed chain's replica of the same revision.
		mirror := must(js.KeyValue(ctx, "REMOTE"))
		watch := must(mirror.Watch(ctx, "marker"))
		defer watch.Stop()
		select {
		case e := <-watch.Updates():
			if e == nil || e.Revision() != 4 || !bytes.Equal(e.Value(), []byte{23}) {
				log.Fatalf("Odin external mirror: %v", e)
			}
		case <-ctx.Done():
			log.Fatal(ctx.Err())
		}
		source := must(js.KeyValue(ctx, "ODIN_EXTERNAL_SOURCE"))
		if e := must(source.Get(ctx, "local")); !bytes.Equal(e.Value(), []byte{24}) {
			log.Fatalf("Odin external source: %v", e)
		}
		sameName := must(js.KeyValue(ctx, "REMOTE_SOURCE"))
		sameNameWatch := must(sameName.Watch(ctx, "after.update"))
		defer sameNameWatch.Stop()
		for {
			select {
			case e, ok := <-sameNameWatch.Updates():
				if !ok {
					log.Fatal("same-name source watch closed before replication")
				}
				if e == nil {
					continue // Initial snapshot may finish before the new key arrives.
				}
				if e.Key() != "after.update" || !bytes.Equal(e.Value(), []byte{27}) {
					log.Fatalf("same-name source after Odin UPDATE: %v", e)
				}
				fmt.Println("PASS: Go watched the external mirror and fresh replication after the same-name source UPDATE")
				return
			case <-ctx.Done():
				log.Fatal(ctx.Err())
			}
		}
	case "topology-local-go":
		origin := must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "GO_TOPO_ORIGIN", Storage: jetstream.MemoryStorage, History: 4}))
		must(origin.Put(ctx, "one.first", []byte{31}))
		must(origin.Put(ctx, "two.next.deep", []byte{32}))
		must(origin.Put(ctx, "outside", []byte{33}))
		must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "GO_TOPO_MIRROR", Storage: jetstream.MemoryStorage, History: 4,
			Mirror: &jetstream.StreamSource{Name: "GO_TOPO_ORIGIN", SubjectTransforms: []jetstream.SubjectTransformConfig{
				{Source: "$KV.GO_TOPO_ORIGIN.one.*", Destination: "$KV.GO_TOPO_MIRROR.one.$1"},
				{Source: "$KV.GO_TOPO_ORIGIN.two.>", Destination: "$KV.GO_TOPO_MIRROR.two.>"},
			}},
		}))
		// Empty destinations make these entries filters, not subject rewrites.
		must(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "GO_TOPO_FILTERED", Storage: jetstream.MemoryStorage, History: 4,
			Mirror: &jetstream.StreamSource{Name: "GO_TOPO_ORIGIN", SubjectTransforms: []jetstream.SubjectTransformConfig{
				{Source: "$KV.GO_TOPO_ORIGIN.one.*"},
				{Source: "$KV.GO_TOPO_ORIGIN.two.>"},
			}},
		}))
	case "topology-local-verify":
		for bucket, value := range map[string]byte{"GO_TOPO_ORIGIN": 34, "GO_TOPO_MIRROR": 34, "ODIN_GO_TRANSFORM": 34} {
			kv := must(js.KeyValue(ctx, bucket))
			for {
				entry, err := kv.Get(ctx, "one.first")
				if err == nil && bytes.Equal(entry.Value(), []byte{value}) {
					break
				}
				select {
				case <-ctx.Done():
					log.Fatalf("%s did not replicate Odin write: %v %v", bucket, entry, err)
				case <-time.After(15 * time.Millisecond):
				}
			}
		}
		fmt.Println("PASS: Go opened and read Odin's transformed mirror; Odin wrote through Go's transformed mirror")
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
		if got := must(o.Get(ctx, "string-for-go")).Value(); string(got) != "Grüße\x00Ω" {
			log.Fatalf("Odin PutString: %q", got)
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
