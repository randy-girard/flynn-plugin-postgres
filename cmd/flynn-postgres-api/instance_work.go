package main

import (
	"context"
	"errors"
	"sync"
)

// Background work on instances under a lease (DATA-17). Nothing in this file
// is about Postgres: it is written to move to flynn/pkg/pluginkit for the other
// datastore plugins.

// errLeaseLost stops a task before its next change. The process that has the
// lease now goes on from what the controller says.
var errLeaseLost = errors.New("this process lost the failover lease")

// workSlots is how many tasks of one kind run at a time: one slot each.
type workSlots chan struct{}

// instanceWork runs tasks next to each other, so that an instance that takes
// long does not hold up the others. An instance has one task at a time.
type instanceWork struct {
	mu   sync.Mutex
	busy map[string]bool
}

// workTask is one running task. A nil task is work that needs no lease, such
// as what a user asked for.
type workTask struct {
	ctx   context.Context
	slots workSlots
}

// start runs fn in the background as soon as slots has room, unless a task for
// one of the instances runs or waits already. ctx ends with the lease; a task
// that still waits for a slot then does not run.
func (w *instanceWork) start(ctx context.Context, slots workSlots, instances []string, fn func(*workTask)) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, name := range instances {
		if w.busy[name] {
			return false
		}
	}
	if w.busy == nil {
		w.busy = map[string]bool{}
	}
	for _, name := range instances {
		w.busy[name] = true
	}
	go func() {
		defer func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			for _, name := range instances {
				delete(w.busy, name)
			}
		}()
		t := &workTask{ctx: ctx}
		if t.moveTo(slots) != nil {
			return
		}
		defer t.leave()
		fn(t)
	}()
	return true
}

// mayChange is asked before each step that changes something.
func (t *workTask) mayChange() error {
	if t != nil && t.ctx.Err() != nil {
		return errLeaseLost
	}
	return nil
}

// context ends when the task must stop waiting.
func (t *workTask) context() context.Context {
	if t == nil {
		return context.Background()
	}
	return t.ctx
}

// moveTo gives the task's slot back and waits for one of slots. A task does
// this before work that takes long, so that short checks always find a slot.
func (t *workTask) moveTo(slots workSlots) error {
	if t == nil {
		return nil
	}
	t.leave()
	select {
	case slots <- struct{}{}:
		t.slots = slots
	case <-t.ctx.Done():
	}
	return t.mayChange()
}

func (t *workTask) leave() {
	if t.slots != nil {
		<-t.slots
		t.slots = nil
	}
}
