package redisfanout

import (
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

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
	channel func(roomID string) string
	local   localBus[T]
	newMsg  func() T
}

func newTier[T proto.Message](
	c *Client, k kind, channel func(string) string, local localBus[T], newMsg func() T,
) *tier[T] {
	return &tier[T]{c: c, kind: k, channel: channel, local: local, newMsg: newMsg}
}

// Publish delivers msg to this node's subscribers synchronously (direct push, before anything
// touches the network) and then queues it for Redis so other nodes' subscribers get it too. It
// never blocks on Redis and has no error to return: if Redis is slow or down the remote copy is
// dropped, which costs other nodes a wake-up, not correctness.
func (t *tier[T]) Publish(roomID string, msg T) {
	t.local.Publish(roomID, msg)
	t.c.enqueue(t.channel(roomID), msg)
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
