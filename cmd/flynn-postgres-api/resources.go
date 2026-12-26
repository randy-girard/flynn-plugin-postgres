package main

import (
	"fmt"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/host/resource"
	"github.com/randy-girard/flynn/pkg/dbruntime"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// instanceResources is the CPU and memory limits for a new instance's job:
// the provider config cpu/memory or the published runtime's
// (dbruntime.ProcessResourcesFor, which refuses a custom size unless
// allow-custom is on and a value below the engine minimum). A follower,
// upgrade copy or replacement with an unpublished runtime (a custom leader)
// and no cpu/memory of its own gets the leader's limits. Nil keeps the
// controller default.
func instanceResources(c any, engine, runtime string, cpu, memory int64, leaderApp string) (resource.Resources, error) {
	type cataloguer interface {
		ListDBRuntimes() (*dbruntime.Catalog, error)
	}
	var cat *dbruntime.Catalog
	if g, ok := c.(cataloguer); ok {
		var err error
		if cat, err = g.ListDBRuntimes(); err != nil {
			return nil, err
		}
	}
	r, err := dbruntime.ProcessResourcesFor(cat, engine, runtime, cpu, memory)
	if err != nil || r != nil || strings.TrimSpace(leaderApp) == "" {
		return r, err
	}
	type releaser interface {
		GetAppRelease(string) (*ct.Release, error)
	}
	if g, ok := c.(releaser); ok {
		if rel, err := g.GetAppRelease(leaderApp); err == nil && rel != nil {
			// The limits of a leader from before the runtimes had any are not
			// the ones of its runtime.
			sized := *rel
			pluginkit.Backfill{Engine: engine, Process: postgres.ProcessName, Catalog: cat}.Apply(&sized)
			return releaseResources(&sized), nil
		}
	}
	return nil, nil
}

// checkRuntime refuses the runtime of a follow request that is not published:
// the follower would get the size of its leader. No runtime asks for that size.
func (h *handler) checkRuntime(name string) error {
	if strings.TrimSpace(name) == "" || h.client == nil {
		return nil
	}
	cat, err := h.client.ListDBRuntimes()
	if err != nil {
		return fmt.Errorf("%w: list the runtimes: %w", errControllerUnavailable, err)
	}
	_, err = dbruntime.Resolve(dbruntime.EnginePostgres, name, *cat, false)
	return err
}

// releaseResources is a copy of the CPU and memory limits of the first
// process in rel that has them.
func releaseResources(rel *ct.Release) resource.Resources {
	if rel == nil {
		return nil
	}
	for _, p := range rel.Processes {
		cpu, mem := p.Resources[resource.TypeCPU], p.Resources[resource.TypeMemory]
		if cpu.Limit == nil || mem.Limit == nil {
			continue
		}
		out := make(resource.Resources)
		out[resource.TypeCPU] = cpu
		out[resource.TypeMemory] = mem
		return out
	}
	return nil
}
