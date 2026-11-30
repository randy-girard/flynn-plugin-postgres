package main

import (
	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// resourceLog writes topology notes into a postgres instance app's log
// (pluginkit.ResourceLog). Tests replace its Addrs and WriteAddr.
var resourceLog = pluginkit.ResourceLog{
	Hostname:      "postgres-plugin",
	ProcessName:   postgres.ProcessName,
	IsInstanceApp: postgres.IsolatedInstanceApp,
}

// writeResourceLog appends line to an instance app's log. Tests replace it.
var writeResourceLog = func(h *handler, appRef, line string) {
	if h == nil || h.client == nil {
		return
	}
	if err := resourceLog.Write(h.client, appRef, line); err != nil && h.log != nil {
		h.log.Error("instance topology log", "app", appRef, "err", err)
	}
}
