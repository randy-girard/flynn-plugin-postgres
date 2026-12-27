package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/host/resource"
	"github.com/randy-girard/flynn/pkg/dbruntime"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// instanceResources is the CPU and memory limits for the job of the new instance
// inst: the size of the request, or what leader has now (pluginkit.InstanceSize). Nil
// keeps the controller default.
func instanceResources(c any, inst, leader *postgres.Instance) (resource.Resources, error) {
	size := pluginkit.InstanceSize{Engine: dbruntime.EnginePostgres, Process: postgres.ProcessName, Runtime: inst.Runtime, CPU: inst.CPU, Memory: inst.Memory}
	if leader != nil {
		size.Leader, size.LeaderRuntime = leader.App, leader.Runtime
	}
	r, err := size.Resources(c)
	var refused *pluginkit.SizeError
	if err != nil && !errors.As(err, &refused) {
		err = fmt.Errorf("%w: %w", errControllerUnavailable, err)
	}
	return r, err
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
