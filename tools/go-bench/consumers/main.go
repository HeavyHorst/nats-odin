package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func expect(ok bool, value any) {
	if !ok {
		panic(fmt.Sprintf("unexpected value: %+v", value))
	}
}
func main() {
	nc, err := nats.Connect(os.Args[1])
	must(err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if os.Args[2] == "setup" {
		_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: "CP_GO", Subjects: []string{"cp.go.*"}, Storage: jetstream.MemoryStorage})
		must(err)
		for _, payload := range []string{"a1", "b2", "c3", "a4", "b5", "a6"} {
			_, err = js.Publish(ctx, "cp.go."+payload[:1], []byte(payload))
			must(err)
		}
		_, err = js.CreateConsumer(ctx, "CP_GO", jetstream.ConsumerConfig{
			Name: "GO_CONFIG", Durable: "GO_CONFIG", Description: "from Go",
			DeliverPolicy: jetstream.DeliverByStartSequencePolicy, OptStartSeq: 2,
			AckPolicy: jetstream.AckAllPolicy, BackOff: []time.Duration{2 * time.Second, 3 * time.Second}, MaxDeliver: 3,
			FilterSubjects: []string{"cp.go.a", "cp.go.b"}, MaxAckPending: 7, MaxWaiting: 9,
			MaxRequestBatch: 3, MaxRequestExpires: time.Second, MaxRequestMaxBytes: 4096,
			Replicas: 1, MemoryStorage: true, SampleFrequency: "25%", Metadata: map[string]string{"owner": "go"},
		})
		must(err)
		fmt.Println("PASS: nats.go v1.47.0 consumer fixture")
		return
	}
	c, err := js.Consumer(ctx, "CP_GO", "ODIN_CONFIG")
	must(err)
	i, err := c.Info(ctx)
	must(err)
	cfg := i.Config
	expect(cfg.Description == "from Odin" && cfg.AckPolicy == jetstream.AckNonePolicy && cfg.DeliverPolicy == jetstream.DeliverLastPerSubjectPolicy, cfg)
	expect(len(cfg.FilterSubjects) == 2 && cfg.FilterSubjects[0] == "cp.go.a" && cfg.FilterSubjects[1] == "cp.go.c", cfg)
	expect(cfg.HeadersOnly && cfg.Metadata["owner"] == "odin" && cfg.InactiveThreshold == time.Minute, cfg)
	expect(cfg.MaxWaiting == 11 && cfg.MaxRequestBatch == 4 && cfg.MaxRequestExpires == 2*time.Second && cfg.MaxRequestMaxBytes == 8192, cfg)
	expect(cfg.Replicas == 1 && cfg.MemoryStorage && cfg.Durable == "ODIN_CONFIG", cfg)
	msgs, err := c.FetchNoWait(4)
	must(err)
	var seqs []uint64
	for m := range msgs.Messages() {
		meta, err := m.Metadata()
		must(err)
		expect(len(m.Data()) == 0 && m.Headers().Get("Nats-Msg-Size") == "2", m)
		seqs = append(seqs, meta.Sequence.Stream)
	}
	must(msgs.Error())
	expect(len(seqs) == 2 && seqs[0] == 3 && seqs[1] == 6, seqs)
	c, err = js.Consumer(ctx, "CP_GO", "GO_CONFIG")
	must(err)
	i, err = c.Info(ctx)
	must(err)
	expect(i.AckFloor.Stream == 6 && i.NumAckPending == 0 && i.NumPending == 0, i)
	c, err = js.Consumer(ctx, "CP_GO", "EPHEMERAL")
	must(err)
	i, err = c.Info(ctx)
	must(err)
	expect(i.Config.Durable == "" && i.Config.AckPolicy == jetstream.AckNonePolicy, i)
	fmt.Println("PASS: Go reads Odin config, headers-only multi-filter delivery, ACK-all/TERM progress, named ephemeral")
}
