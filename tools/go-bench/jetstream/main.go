// Exercise the same durable with the upstream Go client between Odin probes.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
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
	if len(os.Args) > 2 && os.Args[2] == "schedules" {
		stream := must(js.Stream(ctx, "SCHEDULES"))
		cfg := stream.CachedInfo().Config
		if !cfg.AllowBatchPublish || !cfg.AllowMsgSchedules || cfg.Description != "updated" {
			log.Fatalf("unexpected scheduler config: %+v", cfg)
		}
		reader := must(stream.Consumer(ctx, "READER"))
		msg := must(reader.Next(jetstream.FetchContext(ctx)))
		if must(msg.Metadata()).Sequence.Stream != 4 || string(msg.Data()) != "\x04" {
			log.Fatal("Odin reset did not reposition the durable to stream sequence 4")
		}
		cron := must(stream.GetLastMsgForSubject(ctx, "sched.cron")).Header
		if cron.Get(jetstream.ScheduleHeader) != "0 0 9 * * *" || cron.Get(jetstream.ScheduleTargetHeader) != "sched.daily" ||
			cron.Get(jetstream.ScheduleTimeZoneHeader) != "Europe/Berlin" || cron.Get(jetstream.ScheduleTTLHeader) != "never" {
			log.Fatalf("unexpected cron headers: %v", cron)
		}
		every := must(stream.GetLastMsgForSubject(ctx, "sched.every")).Header
		interval, ok := strings.CutPrefix(every.Get(jetstream.ScheduleHeader), "@every ")
		if !ok || must(time.ParseDuration(interval)) != time.Second || every.Get(jetstream.ScheduleSourceHeader) != "sched.input" ||
			must(time.ParseDuration(every.Get(jetstream.ScheduleTTLHeader))) != 30*time.Second {
			log.Fatalf("unexpected sampling headers: %v", every)
		}
		for subject, body := range map[string]string{"sched.output": "*", "sched.sample": "\x04"} {
			consumer := must(stream.CreateConsumer(ctx, jetstream.ConsumerConfig{FilterSubject: subject}))
			delivery := must(consumer.Next(jetstream.FetchContext(ctx)))
			if string(delivery.Data()) != body || subject == "sched.sample" && delivery.Headers().Get(jetstream.MsgRollup) != jetstream.MsgRollupSubject {
				log.Fatalf("unexpected delivery on %s: %q %v", subject, delivery.Data(), delivery.Headers())
			}
		}
		if err := js.DeleteStream(ctx, "SCHEDULES"); err != nil {
			log.Fatal(err)
		}
		fmt.Println("PASS: Go read batch config, reset sequence 4 and cron headers, received scheduled and sampled messages")
		return
	}
	if len(os.Args) > 2 && os.Args[2] == "seed-subject-pages" {
		stream := must(js.CreateStream(ctx, jetstream.StreamConfig{
			Name: "SUBJECT_PAGES", Subjects: []string{"paging.*"}, Storage: jetstream.MemoryStorage,
		}))
		for i := 0; i < 100_001; i++ {
			if err := c.Publish(fmt.Sprintf("paging.%06d", i), nil); err != nil {
				log.Fatal(err)
			}
		}
		if err := c.FlushWithContext(ctx); err != nil {
			log.Fatal(err)
		}
		// Core PONG confirms receipt, not JetStream persistence. Wait for the
		// stream to settle before traversing pages under the same deadline.
		for must(stream.Info(ctx)).State.Msgs < 100_001 {
			time.Sleep(10 * time.Millisecond)
		}
		info := must(stream.Info(ctx, jetstream.WithSubjectFilter("paging.*")))
		if len(info.State.Subjects) != 100_001 || info.State.Subjects["paging.100000"] != 1 {
			log.Fatalf("unexpected subject counts: %d", len(info.State.Subjects))
		}
		return
	}
	if len(os.Args) > 2 && os.Args[2] == "stream-options" {
		stream := must(js.Stream(ctx, "PARITY_STREAM"))
		info := must(stream.Info(ctx, jetstream.WithDeletedDetails(true), jetstream.WithSubjectFilter("parity.hit")))
		cfg := info.Config
		if cfg.MaxMsgs != 29 || cfg.MaxConsumers != 7 || cfg.FirstSeq != 41 || !cfg.DiscardNewPerSubject || cfg.ConsumerLimits.MaxAckPending != 23 {
			log.Fatalf("unexpected Odin stream configuration: %+v", cfg)
		}
		if len(info.State.Deleted) != 1 || info.State.Deleted[0] != 43 || len(info.State.Subjects) != 1 || info.State.Subjects["parity.hit"] != 1 {
			log.Fatalf("unexpected Odin stream state: %+v", info.State)
		}
		msg := must(stream.GetMsg(ctx, 42, jetstream.WithGetMsgSubject("parity.hit")))
		if msg.Subject != "parity.hit" || msg.Sequence != 44 || string(msg.Data) != "\x04" {
			log.Fatalf("unexpected Odin stored message: %+v", msg)
		}
		cas := must(stream.GetLastMsgForSubject(ctx, "parity.cas"))
		ttl := must(time.ParseDuration(cas.Header.Get("Nats-TTL")))
		if cas.Sequence != 45 || string(cas.Data) != "\x0a" || ttl != time.Minute+500*time.Millisecond {
			log.Fatalf("unexpected Odin conditional publish: %+v", cas)
		}
		source := must(js.Stream(ctx, "PARITY_SOURCE")).CachedInfo().Config.Sources
		if len(source) != 1 || source[0].Name != "PARITY_STREAM" || source[0].OptStartSeq != 42 || len(source[0].SubjectTransforms) != 1 || source[0].SubjectTransforms[0].Destination != "parity.transformed" {
			log.Fatalf("unexpected Odin source configuration: %+v", source)
		}
		for _, name := range []string{"PARITY_SOURCE", "PARITY_MIRROR", "PARITY_STREAM"} {
			if err := js.DeleteStream(ctx, name); err != nil {
				log.Fatal(err)
			}
		}
		fmt.Println("PASS: Go read Odin stream configuration, details and next message by subject")
		return
	}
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
