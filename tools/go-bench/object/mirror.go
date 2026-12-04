package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func seedObjectMirror(ctx context.Context, js jetstream.JetStream) {
	const origin, mirror = "GO_SOURCE", "GO_OBJECT_MIRROR"
	source := must(js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: origin}))
	create := func(src, dst string, edit func(*jetstream.StreamSource)) jetstream.Stream {
		spec := &jetstream.StreamSource{
			Name:              "OBJ_" + src,
			SubjectTransforms: []jetstream.SubjectTransformConfig{{Source: "$O." + src + ".>", Destination: "$O." + dst + ".>"}},
		}
		if edit != nil {
			edit(spec)
		}
		// Same config as nats.go v1.47.0 TestObjectStoreMirror.
		return must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "OBJ_" + dst, Mirror: spec, AllowRollup: true}))
	}
	stream := create(origin, mirror, nil)
	target := must(source.Put(ctx, jetstream.ObjectMeta{Name: "path/世界", Opts: &jetstream.ObjectMetaOptions{ChunkSize: 2}},
		strings.NewReader("abc")))
	must(source.AddLink(ctx, "copied-alias", target))
	links := must(js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: "GO_MIRROR_LINKS"}))
	must(links.AddLink(ctx, "to-mirror", &jetstream.ObjectInfo{ObjectMeta: target.ObjectMeta, Bucket: mirror}))
	read := must(js.ObjectStore(ctx, mirror))
	for {
		value, err := read.GetString(ctx, "path/世界")
		if err == nil {
			require(value == "abc", "Go reads the rewritten mirror")
			break
		}
		check(ctx.Err())
		time.Sleep(15 * time.Millisecond)
	}
	require(must(read.GetInfo(ctx, "path/世界")).Bucket == origin, "mirror retains source JSON bucket")
	for {
		alias, err := read.GetInfo(ctx, "copied-alias")
		if err == nil {
			require(alias.Bucket == origin && alias.Opts.Link.Bucket == origin, "mirror retains origin alias and target buckets")
			break
		}
		check(ctx.Err())
		time.Sleep(15 * time.Millisecond)
	}
	evicting := must(stream.Info(ctx)).Config
	evicting.Name = "OBJ_GO_EVICTING"
	evicting.Discard, evicting.MaxBytes = jetstream.DiscardOld, 4096
	evicting.Mirror.SubjectTransforms[0].Destination = "$O.GO_EVICTING.>"
	must(js.CreateStream(ctx, evicting))

	create(origin, "GO_NO_REWRITE", func(s *jetstream.StreamSource) { s.SubjectTransforms = nil })
	create(origin, "GO_PARTIAL", func(s *jetstream.StreamSource) {
		s.SubjectTransforms[0] = jetstream.SubjectTransformConfig{Source: "$O.GO_SOURCE.M.>", Destination: "$O.GO_PARTIAL.M.>"}
	})
	create(origin, "GO_SPLIT", func(s *jetstream.StreamSource) {
		s.SubjectTransforms = []jetstream.SubjectTransformConfig{
			{Source: "$O.GO_SOURCE.M.>", Destination: "$O.GO_SPLIT.M.>"},
			{Source: "$O.GO_SOURCE.C.>", Destination: "$O.GO_SPLIT.C.>"},
		}
	})
	create(origin, "GO_START_SEQ", func(s *jetstream.StreamSource) { s.OptStartSeq = 2 })
	create(origin, "GO_EXTERNAL", func(s *jetstream.StreamSource) {
		s.External = &jetstream.ExternalStream{APIPrefix: "$REMOTE.API", DeliverPrefix: "remote.delivery"}
	})
	create(mirror, "GO_CHAIN", nil)
	must(js.CreateStream(ctx, jetstream.StreamConfig{Name: "OBJ_GO_IMPOSTOR", Subjects: []string{"$O.GO_IMPOSTOR.>"}}))
	create("GO_IMPOSTOR", "GO_BAD_ORIGIN", nil)

	const bad = "GO_BAD_METADATA"
	must(js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: bad}))
	badMirror := create(bad, "GO_BAD_METADATA_MIRROR", nil)
	name := "forged"
	encoded := base64.URLEncoding.EncodeToString([]byte(name))
	// The broker rewrites the subject correctly, but must not make a forged
	// payload whose bucket claims to be the destination acceptable.
	msg := jetstream.ObjectInfo{ObjectMeta: jetstream.ObjectMeta{Name: name}, Bucket: "GO_BAD_METADATA_MIRROR", NUID: "valid-token"}
	must(js.Publish(ctx, "$O."+bad+".M."+encoded, must(json.Marshal(msg))))
	for {
		_, err := badMirror.GetLastMsgForSubject(ctx, "$O.GO_BAD_METADATA_MIRROR.M."+encoded)
		if err == nil {
			break
		}
		check(ctx.Err())
		time.Sleep(15 * time.Millisecond)
	}
	fmt.Println("PASS: Go v1.47.0 reads the Object mirror and seeds unsupported shapes and forged metadata")
}
