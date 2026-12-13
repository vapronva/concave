package registry

import (
	"crypto/rand"
	"encoding/binary"
	"sync"
)

type deployment struct {
	namespace string
	event     LeaderEvent
	subs      map[chan LeaderEvent]struct{}
}

type Registry struct {
	mu    sync.RWMutex
	epoch uint64
	deps  map[string]*deployment
}

type LeaderEvent struct {
	Name      string `json:"name"`
	LeaderPod string `json:"leaderPod"`
	LeaderURL string `json:"leaderUrl"`
	Seq       uint64 `json:"seq"`
	Epoch     uint64 `json:"epoch"`
}

const (
	subscriberBuffer            = 1
	maxSubscribersPerDeployment = 128
)

func New() *Registry {
	return &Registry{
		epoch: newEpoch(),
		deps:  make(map[string]*deployment),
	}
}

func newEpoch() uint64 {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return max(binary.LittleEndian.Uint64(b[:]), 1)
}

func (r *Registry) EnsureDeployment(name, ns string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.deps[name]; !ok {
		r.deps[name] = &deployment{
			namespace: ns,
			event:     LeaderEvent{Name: name, Epoch: r.epoch},
			subs:      make(map[chan LeaderEvent]struct{}),
		}
	}
}

func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.deps))
	for n := range r.deps {
		out = append(out, n)
	}
	return out
}

func (r *Registry) Namespace(name string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.deps[name]
	if !ok {
		return "", false
	}
	return d.namespace, true
}

func (r *Registry) Update(name, leaderPod, leaderURL string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.deps[name]
	if !ok {
		return
	}
	if d.event.LeaderPod == leaderPod && d.event.LeaderURL == leaderURL && d.event.Seq != 0 {
		return
	}
	d.event.LeaderPod = leaderPod
	d.event.LeaderURL = leaderURL
	d.event.Seq++
	for ch := range d.subs {
		select {
		case <-ch:
		default:
		}
		ch <- d.event
	}
}

func (r *Registry) Leader(name string) (LeaderEvent, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, present := r.deps[name]
	if !present {
		return LeaderEvent{Name: name, Epoch: r.epoch}, false
	}
	return d.event, d.event.LeaderURL != ""
}

func (r *Registry) Published(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.deps[name]
	return ok && d.event.Seq != 0
}

func (r *Registry) Subscribe(name string) (<-chan LeaderEvent, func(), bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.deps[name]
	if !ok || len(d.subs) >= maxSubscribersPerDeployment {
		return nil, nil, false
	}
	ch := make(chan LeaderEvent, subscriberBuffer)
	d.subs[ch] = struct{}{}
	if d.event.Seq != 0 {
		ch <- d.event
	}
	cancel := func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(d.subs, ch)
	}
	return ch, cancel, true
}
