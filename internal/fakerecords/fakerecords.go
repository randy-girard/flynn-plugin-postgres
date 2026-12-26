// Package fakerecords has a postgres.InstanceRecords for tests.
package fakerecords

import (
	"errors"
	"slices"
	"sync"

	"github.com/randy-girard/flynn-plugin-postgres"
)

// Records keeps the records in memory.
type Records struct {
	mu    sync.Mutex
	m     map[string]entry
	index uint64
	down  bool
}

type entry struct {
	rec   postgres.InstanceRecord
	index uint64
}

func (r *Records) Get(service string) (postgres.InstanceRecord, uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return postgres.InstanceRecord{}, 0, errors.New("discoverd unavailable")
	}
	e := r.m[service]
	e.rec.Closed = slices.Clone(e.rec.Closed)
	return e.rec, e.index, nil
}

func (r *Records) Put(service string, rec postgres.InstanceRecord, index uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.down {
		return errors.New("discoverd unavailable")
	}
	if r.m[service].index != index {
		return errors.New("wrong index")
	}
	if r.m == nil {
		r.m = map[string]entry{}
	}
	r.index++
	rec.Closed = slices.Clone(rec.Closed)
	r.m[service] = entry{rec, r.index}
	return nil
}

// SetDown makes every call fail, or work again.
func (r *Records) SetDown(down bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.down = down
}

// Forget removes the record of service, as an instance on an older image has
// none.
func (r *Records) Forget(service string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.m, service)
}
