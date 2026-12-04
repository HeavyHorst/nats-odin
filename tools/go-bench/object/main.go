package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func must[T any](v T, e error) T { check(e); return v }
func check(e error) {
	if e != nil {
		panic(e)
	}
}
func require(ok bool, what string) {
	if !ok {
		panic(what)
	}
}

// Go publishes the new metadata before purging the original name. Restore
// the original after UpdateMeta to reproduce the two-reference state without
// relying on timing or a failed broker operation.
func seedRenameOverlap(ctx context.Context, js jetstream.JetStream, bucket jetstream.ObjectStore, name string, value []byte) {
	old := must(bucket.PutBytes(ctx, name, value))
	alias := name + "-other"
	check(bucket.UpdateMeta(ctx, name, jetstream.ObjectMeta{Name: alias}))
	require(must(bucket.GetInfo(ctx, alias)).NUID == old.NUID, "Go rename reused original chunks")
	msg := nats.NewMsg("$O.GO_OBJ.M." + base64.URLEncoding.EncodeToString([]byte(name)))
	msg.Data = must(json.Marshal(old))
	msg.Header.Set("Nats-Rollup", "sub")
	must(js.PublishMsg(ctx, msg))
}

func main() {
	const name = "path/é.世界 >"
	const controlKey, nonBMPKey = "key\a", "key🔑"
	const goNULKey, goNULValue = "key\x00🔑", "Go\x00🔑"
	const odinKey = "key\x00\"\\\U0010FFFF"
	// Go writes this 22 KB key as UTF-8. Escaping each rune as a surrogate
	// pair would exceed Odin's 64 KiB object metadata limit.
	largeKey := strings.Repeat("🔑", 5500)
	goMetadata := map[string]string{"": "empty key", "side": "Go", controlKey: "control", nonBMPKey: "non-BMP", goNULKey: goNULValue, largeKey: "large"}
	goHeaders := nats.Header{"": {"empty key"}, "X-From": {"Go", "second"}, controlKey: {"control", "second"}, nonBMPKey: {"non-BMP"}, goNULKey: {goNULValue}, "X-Null": nil, "X-Empty": {}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if os.Args[2] == "route-setup" || os.Args[2] == "route-verify" {
		objectRouteFixture(ctx, os.Args[1], os.Args[3], os.Args[4], os.Args[2] == "route-setup")
		return
	}
	c := must(nats.Connect("nats://" + os.Args[1]))
	defer c.Close()
	js := must(jetstream.New(c))
	if os.Args[2] == "parity-setup" {
		bucket := must(js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: "GO_PARITY", Storage: jetstream.MemoryStorage, TTL: time.Hour}))
		info := must(bucket.PutBytes(ctx, "go-target", []byte{9}))
		must(bucket.AddLink(ctx, "go-link", info))
		// AddLink intentionally accepts a snapshot of an object in a bucket
		// not yet created; links are bucket-relative names, not pinned NUIDs.
		must(bucket.AddLink(ctx, "go-cross", &jetstream.ObjectInfo{ObjectMeta: jetstream.ObjectMeta{Name: "target/世界 >"}, Bucket: "ODIN_PARITY"}))
		must(bucket.AddBucketLink(ctx, "go-bucket", bucket))
		large := make([]byte, 8*1024*1024+137)
		for i := range large {
			large[i] = byte((i*37 + 9) % 251)
		}
		must(bucket.PutBytes(ctx, "go-large", large))
		must(bucket.PutString(ctx, "string-go", "Go 世界\x00\xff"))
		fmt.Println("PASS: Go link, memory/TTL and large streaming fixtures")
		return
	}
	if os.Args[2] == "parity-verify" {
		bucket := must(js.ObjectStore(ctx, "ODIN_PARITY"))
		file := must(bucket.GetBytes(ctx, "file-large"))
		require(len(file) == 8*1024*1024+137, "Odin file object size")
		for i, b := range file {
			require(b == byte((i*37+9)%251), "Odin file object bytes")
		}
		require(len(must(bucket.GetBytes(ctx, "file-empty"))) == 0, "Odin empty file")
		require(must(bucket.GetString(ctx, "string-odin")) == "Odin 世界\x00\xff", "Odin binary string")
		for i, size := range []int{0, 1, 128*1024 + 17, 8*1024*1024 + 137, 1025} {
			name := fmt.Sprintf("stream-%d", i)
			value := must(bucket.GetBytes(ctx, name))
			require(len(value) == size, "streamed Odin object size")
			for j, b := range value {
				require(b == byte((j*37+9)%251), "streamed Odin object bytes")
			}
			info := must(bucket.GetInfo(ctx, name))
			require(info.Description == "stream metadata" && info.Metadata["side"] == "Odin" && len(info.Headers["X-From"]) == 2, "metadata on streamed Put")
		}
		info := must(bucket.GetInfo(ctx, "target/世界 >"))
		require(info.Description == "put metadata" && info.Metadata["side"] == "Odin" && info.Headers["X-From"][1] == "second", "metadata on buffered Put")
		for _, name := range []string{"renamed-link", "deleted-link", "cross-link"} {
			require(bytes.Equal(must(bucket.GetBytes(ctx, name)), []byte{9}), "Go resolves Odin link "+name)
			info := must(bucket.GetInfo(ctx, name))
			require(info.Size == 0 && info.Chunks == 0 && info.Digest == "" && info.Opts.Link != nil, "link metadata only")
			stream := must(js.Stream(ctx, "OBJ_ODIN_PARITY"))
			_, err := stream.GetLastMsgForSubject(ctx, "$O.ODIN_PARITY.C."+info.NUID)
			require(errors.Is(err, jetstream.ErrMsgNotFound), "link must not write chunks")
		}
		_, err := bucket.Get(ctx, "bucket-link")
		require(errors.Is(err, jetstream.ErrCantGetBucket), "Go recognizes Odin bucket link")
		gb := must(js.ObjectStore(ctx, "GO_PARITY"))
		require(bytes.Equal(must(gb.GetBytes(ctx, "go-target")), []byte{9}), "Delete alias preserved cross-bucket target")
		// Go's own tombstone collision behavior is deliberately retained.
		_, err = bucket.AddLink(ctx, "tombstone", info)
		require(errors.Is(err, jetstream.ErrObjectAlreadyExists), "Go rejects non-link tombstone collision")
		ttl := must(js.ObjectStore(ctx, "ODIN_TTL"))
		status := must(ttl.Status(ctx))
		require(status.TTL() == time.Second && status.Storage() == jetstream.MemoryStorage, "Go reads Odin TTL/memory config")
		fmt.Println("PASS: Go reads Odin streaming data, Put metadata, relative links, bucket links, no link chunks, safe Delete and TTL")
		return
	}
	value := make([]byte, 3*128*1024+17)
	for i := range value {
		value[i] = byte((i*37 + 9) % 251)
	}
	if os.Args[2] == "setup" {
		bucket := must(js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{
			Bucket: "GO_OBJ", Description: "Created by Go", MaxBytes: 8_000_123,
			Compression: true, Metadata: map[string]string{"fixture": "Go"},
		}))
		info := must(bucket.Put(ctx, jetstream.ObjectMeta{Name: name, Description: "Go metadata", Headers: goHeaders, Metadata: goMetadata}, bytes.NewReader(value)))
		require(info.Chunks == 4, "Go chunks")
		must(bucket.Put(ctx, jetstream.ObjectMeta{Name: "go-source", Description: "remove me", Metadata: map[string]string{"old": "value"}}, bytes.NewReader(value)))
		must(bucket.Put(ctx, jetstream.ObjectMeta{Name: "empty"}, nil))
		must(bucket.AddLink(ctx, "link", info))
		must(bucket.Put(ctx, jetstream.ObjectMeta{Name: "over-chunk", Opts: &jetstream.ObjectMetaOptions{ChunkSize: 650 * 1024}}, bytes.NewReader(make([]byte, 650*1024))))
		bad := must(bucket.PutBytes(ctx, "missing-chunk", value))
		stream := must(js.Stream(ctx, "OBJ_GO_OBJ"))
		check(stream.Purge(ctx, jetstream.WithPurgeSubject("$O.GO_OBJ.C."+bad.NUID)))
		bad = must(bucket.PutBytes(ctx, "bad-digest", value))
		hash := sha256.Sum256([]byte("different"))
		bad.Digest = "SHA-256=" + base64.URLEncoding.EncodeToString(hash[:])
		msg := nats.NewMsg("$O.GO_OBJ.M." + base64.URLEncoding.EncodeToString([]byte(bad.Name)))
		msg.Data = must(json.Marshal(bad))
		msg.Header.Set("Nats-Rollup", "sub")
		must(js.PublishMsg(ctx, msg))
		must(js.Publish(ctx, "$O.GO_OBJ.C.old-revive-id", []byte{4}))
		msg = nats.NewMsg("$O.GO_OBJ.M." + base64.URLEncoding.EncodeToString([]byte("revive")))
		msg.Data = must(json.Marshal(jetstream.ObjectInfo{ObjectMeta: jetstream.ObjectMeta{Name: "revive"}, Bucket: "GO_OBJ", NUID: "old-revive-id", Deleted: true}))
		msg.Header.Set("Nats-Rollup", "sub")
		must(js.PublishMsg(ctx, msg))
		seedRenameOverlap(ctx, js, bucket, "alias-replace", value)
		seedRenameOverlap(ctx, js, bucket, "alias-delete", value)
		sealed := must(js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: "GO_SEAL"}))
		must(sealed.Put(ctx, jetstream.ObjectMeta{Name: "item", Description: "Go sealed"}, bytes.NewReader(value)))
		check(sealed.Seal(ctx))
		seedObjectMirror(ctx, js)
		fmt.Println("PASS: Go v1.47.0 fixture")
		return
	}
	sealed := must(js.ObjectStore(ctx, "ODIN_SEAL"))
	sealedStatus := must(sealed.Status(ctx))
	require(sealedStatus.Sealed() && sealedStatus.Description() == "Odin sealed" && sealedStatus.Metadata()["owner"] == "Odin", "Go reads preserved sealed bucket settings")
	require(bytes.Equal(must(sealed.GetBytes(ctx, "item")), value), "Go reads an Odin-sealed object")
	bucket := must(js.ObjectStore(ctx, "ODIN_OBJ"))
	require(bytes.Equal(must(bucket.GetBytes(ctx, name)), value), "Go read of Odin object")
	checkOdinMaps := func(info *jetstream.ObjectInfo, value string) {
		require(len(info.Metadata) == 1 && info.Metadata[odinKey] == value, "Go reads the exact Odin metadata key and value")
		require(len(info.Headers) == 1 && slices.Equal(info.Headers[odinKey], []string{value, "second"}), "Go reads the exact Odin header key and values")
	}
	checkOdinMaps(must(bucket.GetInfo(ctx, name)), "Put\x00🔑")
	require(bytes.Equal(must(bucket.GetBytes(ctx, "race")), value), "Go read of acknowledged CAS winner")
	require(len(must(bucket.GetBytes(ctx, "empty"))) == 0, "Go read Odin empty")
	info := must(bucket.GetInfo(ctx, "remove", jetstream.GetObjectInfoShowDeleted()))
	require(info.Deleted && info.Size == 0 && info.Chunks == 0 && info.Digest == "", "Odin tombstone understood by Go")
	listed := false
	for _, entry := range must(bucket.List(ctx)) {
		require(entry.Name != "remove" && !entry.Deleted, "Go List must omit the Odin tombstone")
		listed = listed || entry.Name == name
	}
	require(listed, "Go List must include the Odin object")
	watch := must(bucket.Watch(ctx))
	seen := map[string]bool{}
watchSnapshot:
	for {
		select {
		case entry, ok := <-watch.Updates():
			require(ok, "Go Watch closed before snapshot")
			if entry == nil {
				break watchSnapshot
			}
			require(!entry.ModTime.IsZero(), "Go Watch timestamp")
			seen[entry.Name] = entry.Deleted
		case <-ctx.Done():
			panic(ctx.Err())
		}
	}
	deleted, found := seen[name]
	require(found && !deleted && seen["remove"], "Go Watch saw Odin data and tombstone before the snapshot marker")
	check(watch.Stop())
	stream := must(js.Stream(ctx, "OBJ_ODIN_OBJ"))
	must(stream.GetLastMsgForSubject(ctx, "$O.ODIN_OBJ.C."+info.NUID))
	gb := must(js.ObjectStore(ctx, "GO_OBJ"))
	renamed := must(gb.GetInfo(ctx, "Odin renamed 世界"))
	_, lookupErr := gb.GetInfo(ctx, "go-source")
	require(errors.Is(lookupErr, jetstream.ErrObjectNotFound), "Odin rename hides the old name in Go")
	old := must(gb.GetInfo(ctx, "go-source", jetstream.GetObjectInfoShowDeleted()))
	require(old.Deleted && old.NUID != renamed.NUID && renamed.Chunks == 4, "Odin rename preserves the target chunks but not their NUID on the tombstone")
	require(renamed.Description == "", "Odin clears the previous description")
	checkOdinMaps(renamed, "Update\x00🔑")
	fmt.Println("PASS: Go reads exact NUL and non-BMP keys and values from Odin Put and UpdateMeta")
	check(gb.Delete(ctx, "go-source"))
	require(bytes.Equal(must(gb.GetBytes(ctx, "Odin renamed 世界")), value), "Go delete of old name preserves renamed bytes")
	before := must(gb.GetInfo(ctx, "odin-source"))
	check(gb.UpdateMeta(ctx, "odin-source", jetstream.ObjectMeta{Name: "Go renamed 世界", Description: "Go rename"}))
	after := must(gb.GetInfo(ctx, "Go renamed 世界"))
	require(before.NUID == after.NUID && before.Digest == after.Digest && before.Chunks == after.Chunks && before.Size == after.Size, "Go rename retains Odin chunk identity")
	status := must(gb.Status(ctx))
	require(status.Description() == "Updated by Odin" && status.IsCompressed() && status.Metadata()["fixture"] == "Go", "Go reads updated bucket status")
	fresh := must(js.ObjectStore(ctx, "NEW_MGMT"))
	require(must(fresh.Status(ctx)).Description() == "Updated existing bucket", "Go opens Odin upserted bucket")
	info = must(gb.GetInfo(ctx, name, jetstream.GetObjectInfoShowDeleted()))
	checkGoTombstone := func(info *jetstream.ObjectInfo) {
		require(info.Deleted && info.Size == 0 && info.Chunks == 0 && info.Digest == "" && info.Description == "Go metadata", "Go reads Odin tombstone")
		require(maps.Equal(info.Metadata, goMetadata) && maps.EqualFunc(info.Headers, goHeaders, slices.Equal[[]string]), "Go metadata and header keys preserved by Odin delete")
		require(info.Headers["X-Null"] == nil && info.Headers["X-Empty"] != nil, "Go null and empty header values remain distinct")
	}
	checkGoTombstone(info)
	foundTombstone := false
	for _, entry := range must(gb.List(ctx, jetstream.ListObjectsShowDeleted())) {
		if entry.Name == name {
			checkGoTombstone(entry)
			foundTombstone = true
		}
	}
	require(foundTombstone, "Go List sees the Odin tombstone with the original metadata")
	fmt.Println("PASS: Go reads exact empty, control and large non-BMP keys, and distinct null/empty headers, after Odin Delete")
	require(bytes.Equal(must(gb.GetBytes(ctx, "revive")), []byte{9, 8}), "Go read the Odin replacement of a tombstone")
	stream = must(js.Stream(ctx, "OBJ_GO_OBJ"))
	must(stream.GetLastMsgForSubject(ctx, "$O.GO_OBJ.C.old-revive-id"))
	require(bytes.Equal(must(gb.GetBytes(ctx, "alias-replace")), []byte{6, 7}), "Go sees new Odin replacement")
	_, err := gb.GetInfo(ctx, "alias-delete")
	require(errors.Is(err, jetstream.ErrObjectNotFound), "Go sees Odin tombstone")
	for _, name := range []string{"alias-replace-other", "alias-delete-other"} {
		require(bytes.Equal(must(gb.GetBytes(ctx, name)), value), "Go can still read chunks through "+name)
	}
	check(js.DeleteObjectStore(ctx, "ODIN_OBJ"))
	fmt.Println("PASS: Go v1.47.0 read and deleted Odin bucket; object/tombstone interoperability verified")
}
