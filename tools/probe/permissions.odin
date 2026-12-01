package main

import "../../nats"
import "core:fmt"
import "core:net"
import "core:strings"

integration_permissions :: proc(endpoint: net.Endpoint) {
	c: nats.Connection
	connect(&c, endpoint, auth = nats.User_Password{"limited", "test"})
	permission_errors := 0
	nats.set_server_error_handler(&c, proc(_: ^nats.Connection, err: nats.Error, detail: string, data: rawptr) {
		count := (^int)(data)
		assert(err == .Permission_Violation)
		expected := "Publish" if count^ == 0 else "Subscription"
		subject := "denied.pub" if count^ == 0 else "denied.sub"
		assert(count^ < 2 && strings.contains(detail, expected) && strings.contains(detail, subject))
		count^ += 1
	}, &permission_errors)
	deliveries := 0
	_, err := nats.subscribe(&c, "reply.odin", on_reply, &deliveries)
	assert(err == .None)
	assert(nats.publish(&c, "denied.pub", nil) == .None)
	queue: nats.Receive_Queue
	sid, queue_err := nats.subscribe_queue(&c, &queue, "denied.sub", group = "denied-group")
	assert(queue_err == .None)
	denied := false
	err = nats.next_message(&queue, proc(_: ^nats.Connection, _: nats.Message, err: nats.Error, data: rawptr) {
		assert(err == .Permission_Violation)
		(^bool)(data)^ = true
	}, &denied)
	assert(err == .None)
	assert(nats.publish(&c, "reply.odin", nil) == .None)
	flush(&c)
	assert(c.state == .Ready && c.error == .None && nats.last_error(&c) == .Permission_Violation && permission_errors == 2 && deliveries == 1 && denied)
	assert(nats.unsubscribe(&c, sid) == .None && nats.destroy_receive_queue(&queue) == .None)
	close(&c)
	fmt.println("PASS: denied publish and subscribe reported asynchronously; allowed subscription still receives")
}
