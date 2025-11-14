package store

import "sync"

type subscriber = chan SessionRow

type notifier struct {
	mu   sync.RWMutex
	subs map[subscriber]struct{}
}

func newNotifier() *notifier {
	return &notifier{subs: make(map[subscriber]struct{})}
}

func (n *notifier) subscribe() (subscriber, func()) {
	ch := make(chan SessionRow, 8)
	n.mu.Lock()
	n.subs[ch] = struct{}{}
	n.mu.Unlock()
	cancel := func() {
		n.mu.Lock()
		delete(n.subs, ch)
		n.mu.Unlock()
		close(ch)
	}
	return ch, cancel
}

func (n *notifier) publish(row SessionRow) {
	n.mu.RLock()
	for ch := range n.subs {
		select {
		case ch <- row:
		default:
			// переполнен — молча пропустим
		}
	}
	n.mu.RUnlock()
}
