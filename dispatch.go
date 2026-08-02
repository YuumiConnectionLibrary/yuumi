package yuumi

import "sync"

type callbackEventKind byte

const (
	callbackConnected callbackEventKind = iota
	callbackDisconnected
	callbackHeartbeat
	callbackError
)

type callbackEvent struct {
	kind       callbackEventKind
	session    SessionView
	disconnect DisconnectEvent
	heartbeat  HeartbeatEvent
	err        error
	terminal   bool
}

type callbackQueue struct {
	mu          sync.Mutex
	ready       *sync.Cond
	items       []callbackEvent
	normalCount int
	normalLimit int
	closed      bool
}

func newCallbackQueue(limit int) *callbackQueue {
	queue := &callbackQueue{normalLimit: limit}
	queue.ready = sync.NewCond(&queue.mu)
	return queue
}

func (q *callbackQueue) push(event callbackEvent) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	if !event.terminal && q.normalCount >= q.normalLimit {
		return false
	}
	if !event.terminal {
		q.normalCount++
	}
	q.items = append(q.items, event)
	q.ready.Signal()
	return true
}

func (q *callbackQueue) pop() (callbackEvent, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.items) == 0 && !q.closed {
		q.ready.Wait()
	}
	if len(q.items) == 0 {
		return callbackEvent{}, false
	}
	event := q.items[0]
	copy(q.items, q.items[1:])
	q.items = q.items[:len(q.items)-1]
	if !event.terminal {
		q.normalCount--
	}
	return event, true
}

func (q *callbackQueue) close(discard bool) {
	q.mu.Lock()
	if discard {
		q.items = nil
		q.normalCount = 0
	}
	q.closed = true
	q.ready.Broadcast()
	q.mu.Unlock()
}

/*
 * dispatch.go: Bounded serial callback admission with reserved terminal delivery.
 * - Normal callbacks consume exactly CallbackBuffer slots and never block the IPC reader.
 * - Fatal error and disconnected events use reserved internal space in the same FIFO.
 * - One consumer provides non-overlap and preserves lifecycle order across replacement sessions.
 */
