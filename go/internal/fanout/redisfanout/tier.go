package redisfanout

import (
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	aetherv1 "github.com/SamarthParnami/aether/go/gen/aether/v1"
	"github.com/SamarthParnami/aether/go/internal/fanout"
)

type kind uint8

const (
	kindEvent kind = iota + 1
	kindEphemeral
)

// localBus is the in-process half of a tier: fanout.Memory for events, fanout.MemoryEphemeral for
// ephemerals. Reusing them is what makes local delivery behave exactly like the in-memory buses —
// subscription order, handlers outside locks, panic isolation, live-only.
type localBus[T any] interface {
	Publish(roomID string, msg T)
	Subscribe(roomID string, fn func(T)) fanout.Subscription
}

// tier is one delivery tier (durable events or ephemerals) over a Client. Every subscriber on this
// node — whatever published the message — is reached through the same local bus, so subscription
// order holds across local and remote messages alike.
type tier[T proto.Message] struct {
	c       *Client
	kind    kind
	lane    *lane // this tier's own queues
	channel func(roomID string) string
	local   localBus[T]
	newMsg  func() T

	// toWire is what goes to Redis for a published message, and fromWire restores what the wire
	// form leaves out on arrival; nil means the whole message travels.
	toWire   func(T) T
	fromWire func(roomID string, msg T)
}

func newTier[T proto.Message](
	c *Client, k kind, l *lane, channel func(string) string, local localBus[T], newMsg func() T,
	toWire func(T) T, fromWire func(string, T),
) *tier[T] {
	return &tier[T]{
		c: c, kind: k, lane: l, channel: channel, local: local, newMsg: newMsg,
		toWire: toWire, fromWire: fromWire,
	}
}

// eventWake is the durable tier's wire form: room_seq alone. Every durable delivery is only a
// wake-up to roomruntime.Tail, which reads the events from the log, so the rest of the Event (its
// body, origin, timestamps) would be bytes through Redis and out to every subscribed node that no
// reader uses. The room travels as the channel.
func eventWake(e *aetherv1.Event) *aetherv1.Event { return &aetherv1.Event{RoomSeq: e.GetRoomSeq()} }

func eventFromWake(roomID string, e *aetherv1.Event) { e.RoomId = roomID }

// Publish delivers msg to this node's subscribers synchronously (direct push, before anything
// touches the network) and then queues it for Redis so other nodes' subscribers get it too. It
// never blocks on Redis and has no error to return: if Redis is slow or down the remote copy is
// dropped, which costs other nodes a wake-up, not correctness.
func (t *tier[T]) Publish(roomID string, msg T) {
	t.local.Publish(roomID, msg)
	wire := msg
	if t.toWire != nil {
		wire = t.toWire(msg)
	}
	t.c.enqueue(t.lane, t.channel(roomID), wire)
}

// Subscribe registers fn for roomID's messages from every node. The room's Redis channel is
// subscribed on first use and released when the last local subscriber cancels. While the
// subscription connection is healthy, Subscribe waits (briefly, bounded) for Redis to confirm a new
// channel, so a message another node publishes after Subscribe returns is delivered; while Redis is
// down it returns at once and only this node's own publishes arrive until Redis is back.
func (t *tier[T]) Subscribe(roomID string, fn func(T)) fanout.Subscription {
	ch := t.channel(roomID)
	local := t.local.Subscribe(roomID, fn)
	ready, down, wait := t.c.acquire(ch, roomID, t.kind)
	if wait {
		timer := time.NewTimer(t.c.cfg.subscribeWait)
		select {
		case <-ready:
		case <-down:
		case <-t.c.done:
		case <-timer.C:
		}
		timer.Stop()
	}
	return &subscription{local: local, release: func() { t.c.release(ch) }}
}

// deliverRemote decodes a message another node published and hands it to local subscribers.
func (t *tier[T]) deliverRemote(roomID string, body []byte) bool {
	msg := t.newMsg()
	if err := proto.Unmarshal(body, msg); err != nil {
		return false
	}
	if t.fromWire != nil {
		t.fromWire(roomID, msg)
	}
	t.local.Publish(roomID, msg)
	return true
}

// subscription cancels the local registration and drops this subscriber's reference to the Redis
// channel. Like fanout.Subscription it is not synchronized with a delivery already in flight, so
// a handler may see one trailing message after Cancel.
type subscription struct {
	once    sync.Once
	local   fanout.Subscription
	release func()
}

func (s *subscription) Cancel() {
	s.once.Do(func() {
		s.local.Cancel()
		s.release()
	})
}
