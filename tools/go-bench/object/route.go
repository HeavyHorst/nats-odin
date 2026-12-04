package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func objectRouteFixture(ctx context.Context, url, ownerURL, mode string, setup bool) {
	c := must(nats.Connect(url, nats.CustomInboxPrefix("objectRouteInbox")))
	defer c.Close()
	var routed jetstream.JetStream
	if mode == "domain" {
		routed = must(jetstream.NewWithDomain(c, "OBJECT_HUB"))
	} else {
		routed = must(jetstream.NewWithAPIPrefix(c, "fromObject."))
	}
	const shared, mirror, mirrorOrigin, localOnly = "ROUTE_SHARED", "ROUTE_MIRROR", "ROUTE_ORIGIN", "ROUTE_LOCAL"
	if setup {
		owner := must(nats.Connect(ownerURL))
		defer owner.Close()
		origin := must(jetstream.New(owner))
		local := must(jetstream.New(c))
		if mode == "domain" {
			local = must(jetstream.NewWithDomain(c, "OBJECT_LEAF"))
		}
		for _, name := range []string{shared, localOnly} {
			b := must(local.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: name}))
			must(b.PutBytes(ctx, "same", []byte{7}))
		}
		must(routed.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: shared}))
		// Each shared bucket is seeded from its owning account/domain. The
		// control-plane Route does not disambiguate identical data subjects.
		// Use a distinct origin for the mirror: broker mirror-direct routing
		// can answer a source direct get from the transformed mirror.
		must(routed.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: mirrorOrigin}))
		for _, name := range []string{shared, mirrorOrigin} {
			b := must(origin.ObjectStore(ctx, name))
			must(b.Put(ctx, jetstream.ObjectMeta{Name: "same", Opts: &jetstream.ObjectMetaOptions{ChunkSize: 2}}, strings.NewReader("\x0b\x0c\x0d")))
			must(b.PutString(ctx, "remote-only", "seed"))
		}
		must(routed.CreateStream(ctx, jetstream.StreamConfig{Name: "OBJ_" + mirror, AllowRollup: true, Mirror: &jetstream.StreamSource{
			Name:              "OBJ_" + mirrorOrigin,
			SubjectTransforms: []jetstream.SubjectTransformConfig{{Source: "$O." + mirrorOrigin + ".>", Destination: "$O." + mirror + ".>"}},
		}}))
		m := must(origin.ObjectStore(ctx, mirror))
		for {
			if _, err := m.GetInfo(ctx, "remote-only"); err == nil {
				break
			}
			check(ctx.Err())
			time.Sleep(15 * time.Millisecond)
		}
		fmt.Println("PASS: Go routed create and Object Store fixtures", mode)
		return
	}
	b := must(routed.ObjectStore(ctx, "ROUTE_WRITES"))
	require(slices.Equal(must(b.GetBytes(ctx, "odin")), []byte{21, 22, 23}), "Go routed read of Odin chunks")
	require(slices.Equal(must(b.GetBytes(ctx, "cross")), []byte{11, 12, 13}), "Go routed cross-bucket link")
	_, err := b.GetBytes(ctx, "bucket")
	require(errors.Is(err, jetstream.ErrCantGetBucket), "Go routed bucket link")
	_, err = b.GetBytes(ctx, "local-only-link")
	require(errors.Is(err, jetstream.ErrBucketNotFound), "Go does not fall back to the local link target")
	list := must(b.List(ctx))
	require(len(list) == 4, "Go routed watch/list sees Odin metadata")
	fmt.Println("PASS: Go routed Get/List and links read Odin Object Store data", mode)
}
