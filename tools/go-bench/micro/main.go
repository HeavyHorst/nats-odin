package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
)

func check(ok bool, expression string) {
	if !ok {
		log.Fatal(expression)
	}
}

func main() {
	if len(os.Args) != 2 {
		log.Fatalf("usage: %s HOST:PORT", os.Args[0])
	}
	nc, err := nats.Connect(os.Args[1], nats.Timeout(time.Second))
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()
	request := func(subject string, data []byte) *nats.Msg {
		msg, err := nc.Request(subject, data, time.Second)
		if err != nil {
			log.Fatalf("request %s: %v", subject, err)
		}
		return msg
	}
	query := func(verb micro.Verb, name, id string, response any) {
		subject, err := micro.ControlSubject(verb, name, id)
		if err != nil {
			log.Fatal(err)
		}
		if err := json.Unmarshal(request(subject, nil).Data, response); err != nil {
			log.Fatalf("decode %s: %v", subject, err)
		}
	}
	var ping micro.Ping
	query(micro.PingVerb, "", "", &ping)
	check(ping.Type == micro.PingResponseType && ping.Name == "odin-go" && ping.ID != "" && ping.Version == "1.0.0", "PING identity")
	check(ping.Metadata["implementation"] == "odin", "PING metadata")

	var info micro.Info
	query(micro.InfoVerb, ping.Name, "", &info)
	check(info.Type == micro.InfoResponseType && info.ID == ping.ID && info.Description == "Go smoke test", "INFO identity")
	check(len(info.Endpoints) == 3, "INFO endpoint count")
	for i, name := range []string{"echo", "conflict", "stop"} {
		e := info.Endpoints[i]
		check(e.Name == name && e.Subject == "micro.go."+name && e.QueueGroup == micro.DefaultQueueGroup, "INFO endpoint "+name)
	}
	payload := []byte{0, 0xff, 0x0a}
	check(bytes.Equal(request(info.Endpoints[0].Subject, payload).Data, payload), "echo payload")
	r := request(info.Endpoints[1].Subject, payload)
	check(bytes.Equal(r.Data, payload) && r.Header.Get(micro.ErrorCodeHeader) == "409" && r.Header.Get(micro.ErrorHeader) == "conflict", "error headers and payload")

	var stats micro.Stats
	query(micro.StatsVerb, ping.Name, ping.ID, &stats)
	check(stats.Type == micro.StatsResponseType && stats.ID == ping.ID && !stats.Started.IsZero(), "STATS identity and timestamp")
	check(len(stats.Endpoints) == 3, "STATS endpoint count")
	e := stats.Endpoints[1]
	check(e.NumRequests == 1 && e.NumErrors == 1 && e.LastError == "409:conflict" && e.ProcessingTime == e.AverageProcessingTime, "STATS error")

	request(info.Endpoints[2].Subject, nil)
	deadline := time.Now().Add(time.Second)
	for {
		_, err := nc.Request(info.Endpoints[0].Subject, payload, 100*time.Millisecond)
		if errors.Is(err, nats.ErrNoResponders) {
			break
		}
		if time.Now().After(deadline) {
			log.Fatalf("expected service to stop; final request returned %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	fmt.Println("PASS: nats.go micro discovery, binary reply, service error, and stop")
}
