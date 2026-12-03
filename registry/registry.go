// Package registry tracks the workers a runner knows about, its own and those
// belonging to other runners, so a worker can find another by name and be told
// when one it is waiting for becomes ready.
//
// A runner owns one registry and shares it with its workers. Workers are kept
// under the runner they belong to, so a local one is told apart from a remote
// one, and each name is registered at most once.
//
// Experimental: this package may still change in a minor release.
package registry

import (
	"context"
	"log/slog"
	"sync"
)

// WorkerReadyData is what a worker reports about itself when it becomes ready.
type WorkerReadyData struct {
	// WorkerName is the worker's name.
	WorkerName string
	// Runner is the name of the runner managing it.
	Runner string
}

// WorkerErrorData describes a worker that failed.
type WorkerErrorData struct {
	// WorkerName is the name of the worker that failed.
	WorkerName string
	// Error describes the failure.
	Error string
}

// WorkerRegistryEntry is one worker in a snapshot of the registry.
type WorkerRegistryEntry struct {
	// Name is the worker's name.
	Name string
	// Parent is the name of the worker's parent, empty for a root worker.
	Parent string
	// Active reports whether the worker is currently active.
	Active bool
	// Bridged reports whether the worker is bridged.
	Bridged bool
	// StartedAt is when the worker became ready, as a Unix timestamp, and zero
	// when it has not.
	StartedAt float64
}

// WatchHandler is called with a worker's data when that worker registers.
type WatchHandler func(ctx context.Context, data WorkerReadyData)

// watch is one registered interest in a worker becoming ready.
type watch struct {
	key     string
	handler WatchHandler
}

// WorkerRegistry tracks the workers known to one runner.
//
// It is safe for concurrent use.
type WorkerRegistry struct {
	runnerName string

	mu sync.Mutex
	// local holds the workers belonging to this runner.
	local *workerSet
	// remote holds the workers of every other runner, by runner, and
	// remoteRunners the runners in the order they were first heard from, so a
	// name registered under two of them resolves to the earlier one.
	remote        map[string]*workerSet
	remoteRunners []string
	// watches holds the interests in each worker name.
	watches map[string][]watch
}

// workerSet holds workers by name and remembers the order they registered in,
// which is the order they are listed in.
type workerSet struct {
	names  []string
	byName map[string]WorkerReadyData
}

func newWorkerSet() *workerSet {
	return &workerSet{byName: make(map[string]WorkerReadyData)}
}

func (s *workerSet) get(name string) (WorkerReadyData, bool) {
	d, ok := s.byName[name]
	return d, ok
}

func (s *workerSet) add(d WorkerReadyData) {
	s.names = append(s.names, d.WorkerName)
	s.byName[d.WorkerName] = d
}

// New builds a registry owned by the named runner.
func New(runnerName string) *WorkerRegistry {
	return &WorkerRegistry{
		runnerName: runnerName,
		local:      newWorkerSet(),
		remote:     make(map[string]*workerSet),
		watches:    make(map[string][]watch),
	}
}

// RunnerName is the name of the runner that owns this registry.
func (r *WorkerRegistry) RunnerName() string { return r.runnerName }

// LocalWorkers are the names of the workers registered under this runner, in
// the order they registered.
func (r *WorkerRegistry) LocalWorkers() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.local.names...)
}

// RemoteWorkers are the names of the workers registered under other runners,
// grouped by runner in the order the runners were first heard from, and in the
// order they registered within each.
func (r *WorkerRegistry) RemoteWorkers() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := []string{}
	for _, runner := range r.remoteRunners {
		out = append(out, r.remote[runner].names...)
	}
	return out
}

// Get looks a worker up by name, reporting whether it is registered at all. A
// local worker comes first; a name registered under two remote runners
// resolves to the runner heard from first.
func (r *WorkerRegistry) Get(workerName string) (WorkerReadyData, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.getLocked(workerName)
}

// getLocked is Get with the lock already held.
func (r *WorkerRegistry) getLocked(workerName string) (WorkerReadyData, bool) {
	if d, ok := r.local.get(workerName); ok {
		return d, true
	}
	for _, runner := range r.remoteRunners {
		if d, ok := r.remote[runner].get(workerName); ok {
			return d, true
		}
	}
	return WorkerReadyData{}, false
}

// Contains reports whether a worker of that name is registered.
func (r *WorkerRegistry) Contains(workerName string) bool {
	_, ok := r.Get(workerName)
	return ok
}

// Watch asks to be told when the named worker registers, and calls handler
// straight away when it already has.
//
// key identifies the watcher, so watching the same worker twice from the same
// place is a no-op rather than firing the handler twice. Handler functions
// cannot be compared, so the caller names the interest instead. It matters
// because a parent can reach the same watch by two routes,
// adding a child worker and declaring a ready handler for it by name.
func (r *WorkerRegistry) Watch(ctx context.Context, workerName, key string, handler WatchHandler) {
	r.mu.Lock()
	for _, w := range r.watches[workerName] {
		if w.key == key {
			r.mu.Unlock()
			return
		}
	}
	r.watches[workerName] = append(r.watches[workerName], watch{key: key, handler: handler})
	existing, registered := r.getLocked(workerName)
	r.mu.Unlock()

	if registered {
		handler(ctx, existing)
	}
}

// Register records a worker and tells whoever was watching for it. It reports
// whether the worker was new; registering one already known changes nothing.
func (r *WorkerRegistry) Register(ctx context.Context, data WorkerReadyData) bool {
	r.mu.Lock()

	isLocal := data.Runner == r.runnerName
	target := r.local
	if !isLocal {
		if r.remote[data.Runner] == nil {
			r.remote[data.Runner] = newWorkerSet()
			r.remoteRunners = append(r.remoteRunners, data.Runner)
		}
		target = r.remote[data.Runner]
	}

	if _, ok := target.get(data.WorkerName); ok {
		r.mu.Unlock()
		return false
	}

	// The same name under two runners is not rejected, because neither runner is
	// authoritative over the other, but it is reported: whoever looks the name up
	// reaches only one of them.
	if existing, ok := r.getLocked(data.WorkerName); ok && existing.Runner != data.Runner {
		slog.Warn("worker registered under two runners",
			"worker", data.WorkerName, "runners", []string{existing.Runner, data.Runner})
	}

	target.add(data)
	handlers := append([]watch(nil), r.watches[data.WorkerName]...)
	r.mu.Unlock()

	locality := data.Runner
	if isLocal {
		locality = "local"
	}
	slog.Debug("worker ready", "worker", data.WorkerName, "runner", locality)

	for _, w := range handlers {
		w.handler(ctx, data)
	}
	return true
}
