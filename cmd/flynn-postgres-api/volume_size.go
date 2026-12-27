package main

import (
	"fmt"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/dbruntime"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// instanceVolumeSize is the data volume size for a new instance: the
// provider config disk or the published runtime's disk
// (dbruntime.VolumeSize), or what it keeps from the follower that it replaces
// (Instance.Own). A follower gets at least its leader's volume size,
// so a replica never has less room than the data it copies. Zero is the
// host default (20 GiB).
func instanceVolumeSize(c any, inst *postgres.Instance, leaderApp string) (int64, error) {
	type cataloguer interface {
		ListDBRuntimes() (*dbruntime.Catalog, error)
	}
	var cat *dbruntime.Catalog
	if g, ok := c.(cataloguer); ok {
		var err error
		if cat, err = g.ListDBRuntimes(); err != nil {
			return 0, fmt.Errorf("%w: list the runtimes: %w", errControllerUnavailable, err)
		}
	}
	size, err := dbruntime.VolumeSize(cat, dbruntime.EnginePostgres, inst.Runtime, inst.Disk)
	if inst.Own != nil {
		size, err = inst.Own.Volume, nil
	}
	if err != nil || strings.TrimSpace(leaderApp) == "" {
		return size, err
	}
	type releaser interface {
		GetAppRelease(string) (*ct.Release, error)
	}
	if g, ok := c.(releaser); ok {
		rel, err := g.GetAppRelease(leaderApp)
		if err != nil && !isNotFound(err) {
			return 0, fmt.Errorf("%w: read the volume size of %s: %w", errControllerUnavailable, leaderApp, err)
		}
		if err == nil && rel != nil {
			return pluginkit.FollowerVolume(size, rel), nil
		}
	}
	return size, nil
}
