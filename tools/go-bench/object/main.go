package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := must(nats.Connect("nats://" + os.Args[1]))
	defer c.Close()
	js := must(jetstream.New(c))
	value := make([]byte, 3*128*1024+17)
	for i := range value {
		value[i] = byte((i*37 + 9) % 251)
	}
	if os.Args[2] == "setup" {
		bucket := must(js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{
			Bucket: "GO_OBJ", Description: "Created by Go", MaxBytes: 8_000_123,
			Compression: true, Metadata: map[string]string{"fixture": "Go"},
		}))
		info := must(bucket.Put(ctx, jetstream.ObjectMeta{Name: name, Description: "Go metadata", Headers: nats.Header{"X-From": {"Go", "second"}}, Metadata: map[string]string{"side": "Go"}}, bytes.NewReader(value)))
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
		fmt.Println("PASS: Go v1.47.0 fixture")
		return
	}
	sealed := must(js.ObjectStore(ctx, "ODIN_SEAL"))
	sealedStatus := must(sealed.Status(ctx))
	require(sealedStatus.Sealed() && sealedStatus.Description() == "Odin sealed" && sealedStatus.Metadata()["owner"] == "Odin", "Go reads preserved sealed bucket settings")
	require(bytes.Equal(must(sealed.GetBytes(ctx, "item")), value), "Go reads an Odin-sealed object")
	bucket := must(js.ObjectStore(ctx, "ODIN_OBJ"))
	require(bytes.Equal(must(bucket.GetBytes(ctx, name)), value), "Go read of Odin object")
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
	require(renamed.Description == "" && len(renamed.Metadata) == 0 && len(renamed.Headers["X-Rename"]) == 2 && renamed.Headers["X-Rename"][0] == "first" && renamed.Headers["X-Rename"][1] == "second", "Odin replaces metadata and owns input headers")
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
	require(info.Deleted && info.Description == "Go metadata" && info.Metadata["side"] == "Go" && len(info.Headers["X-From"]) == 2, "Go metadata preserved by Odin delete")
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
