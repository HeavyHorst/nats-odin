package main

import js "../../jetstream"
import "../../nats"
import "core:fmt"
import "core:net"
import "core:strings"
import "core:time"

object_probe_delete_permissions :: proc(endpoint: net.Endpoint) {
	admin, limited: nats.Connection
	connect(&admin, endpoint, auth = nats.User_Password{"admin", "test"})
	defer close(&admin)
	for user in ([2]string{"info-delete", "delete-only"}) {
		r: Object_Probe_Result
		assert(js.object_bucket_create(&admin, {name = "DELETE_ACL"}, object_probe_bucket, &r) == .None)
		object_probe_wait(&r)
		connect(&limited, endpoint, auth = nats.User_Password{user, "test"})
		denials := 0
		nats.set_server_error_handler(&limited, proc(_: ^nats.Connection, err: nats.Error, detail: string, data: rawptr) {
			assert(err == .Permission_Violation && strings.contains(detail, "$JS.API.STREAM.INFO.OBJ_DELETE_ACL"), detail)
			(^int)(data)^ += 1
		}, &denials)
		r = {}
		assert(js.object_bucket_delete(&limited, "DELETE_ACL", object_probe_deleted, &r, timeout = 500 * time.Millisecond) == .None)
		if user == "delete-only" {
			object_probe_wait(&r, nats.Error.Timeout)
			assert(denials == 1)
			r = {}
			assert(js.object_bucket_open(&admin, "DELETE_ACL", object_probe_bucket, &r) == .None)
			object_probe_wait(&r)
			r = {}
			_, err := js.stream_delete(&limited, "OBJ_DELETE_ACL", proc(c: ^nats.Connection, result: js.Delete_Result, err: js.Error, data: rawptr) {
				assert(err == nil && result.success)
				object_probe_deleted(c, nil, data)
			}, &r)
			assert(err == .None)
		}
		object_probe_wait(&r)
		assert(denials == int(user == "delete-only"))
		r = {}
		assert(js.object_bucket_open(&admin, "DELETE_ACL", object_probe_bucket, &r) == .None)
		object_probe_wait(&r, js.Object_Error.Bucket_Not_Found)
		close(&limited)
	}
	fmt.println("PASS: Object bucket delete requires exact INFO + DELETE; DELETE-only cannot mutate through Object API but can call stream_delete")
}
