# Flynn Postgres plugin

Tenant provider `postgres` at `postgres-plugin.discoverd`. Never call
`postgres-api.discoverd` or copy the platform appliance superuser into tenant env.

Each resource is one app, one volume, one node. Followers are separate resources.
A follower's tenant login is its own read-only role (`ReaderUser`, created on
the leader before the base backup, since replication copies roles); its
`AppUser` stays the replicated leader app role for the plugin and replication.
That read-only role never gets a write privilege, also not after a promote or an
unfollow: the resource row switches to the app role instead (`promoted_login.go`),
and an unfollowed copy's app role gets its own password.
Its reads on dashboard users' tables come from `FollowerReaderOwnersSQL`: only
the owner of a table can grant them, or take them back before `DROP ROLE`
(`RevokeReaderOwnersSQL`), so the app role joins each owner for that statement.
The store is per API process (web scales to 2), so its database list can be
stale: SQL against an instance uses the instance's own listing, not the store.
Before a decision on an instance's role, leader, followers or login, read it
with `refreshInstance` / `refreshFollowers` (`fresh.go`), not `store.Get`. They
leave an instance alone while this process changes it (`changing`): a new
long-running change must be visible there. Delete an instance with
`removeInstance` (`destroy.go`), which takes what it replaced along, in the order
that the controller needs. More than one resource can need an instance after a
promote or failover: a DELETE goes through `destroyResource`, which asks
`pluginkit.AddOns` whether the instance goes too, and refuses (`Destroy.InUse`,
409) while an app needs a URL of the resource. Before the first instance goes,
`usedElsewhere` refuses (`Destroy.UsedElsewhere`, 409) while an app keeps a variable
that names one of them: the controller would refuse that deletion later. The backups
go last, after every instance. Every app that goes is marked
by `deleteInstanceApps`, so that the other process does not use it.
Synchronous replication (DATA-151, `pg:sync`, off by default) is an order of the API and a state of
the instance, both in the `InstanceRecord` (`sync.go` in the root, in `cmd/flynn-postgres-api` and in
`cmd/flynn-postgres`). Keep these rules: `synchronous_standby_names` names one follower, the one that a
failover promotes, never `*` and never two; the state names it only after a commit that began after
its connection was confirmed; no failover goes to another one (`syncLacks`). A primary that starts
with the option on waits until the API names a follower. The plugin's own SQL runs with
`synchronous_commit=local`, else a job that starts hangs while writes wait; a change that a user gets
an OK for goes through `confirmed`.
Tenant resource env never carries `FLYNN_POSTGRES_PRIMARY_URL`.
No in-place resize: pg:upgrade follows, waits, then promotes.
Every role change (upgrade, promote, failover, unfollow, restart on the image),
and the replacement of a follower at the end of an upgrade, goes through `cmd/flynn-postgres-api/switch.go` and `pluginkit.Adoption`
(DATA-21). Keep these rules: take the lock (`claim`) and read the roles under it
(`checkRoles`); never replace a primary without `proveComplete`; never undo a
primary that is `Open` in its `InstanceRecord` (`record.go`, written by
`cmd/flynn-postgres` before it registers); never promote in place of a primary that nobody can stop
without `waitCutOff` (it stops itself after 20 s, `cmd/flynn-postgres/cutoff.go`, DATA-138); never delete the last copy; a new step
must survive a crash (`TestOtherProcessSettlesACrashedSwitch` stops at each
controller write). Before a step deletes an instance that no user asked to delete, or
begins an upgrade, it compares the data (`lost_data.go`, NEW-223): `lostData` for a
follower or a copy, `dropIf(h.refuseLastCopy)` when only its release names the primary.
A server that cannot be read is an error (`errDataUnknown`) and no permission. Ask a primary with
`readIdentity` (`primary_wal.go`), not with SQL: its app can have every connection of the login in
use, and a `VACUUM FULL` that waits for a follower stops new ones. A WAL position
alone does not show that a primary has the data of its follower: one on an older volume passes it, so
`noteAhead` marks the follower before that. A restart can destroy the data that only such a follower
has, so a step that restarts a follower asks `ownData` first. Compare followers with each other only
while no primary runs (`noteHadMore`): later they can have WAL of the new one. A promoted server
begins a new timeline (`role_signals` in `start.sh`, `cmd/flynn-postgres/timeline.go`, DATA-112), but
one on an older image does not, so the comparison stays. Nothing starts a follower on an older image
as a primary before its data directory names the new timeline (`refuseUnsaved`). So the switch stays
stored until the release of each such follower says it (`errNotMarked`). When the new primary stays
and only the rest fails, the switch stays stored for another try (`errUnfinished`). Neither may keep
a failover away.
`cli.job_token` is true (NEW-88): `flynn pg:<task>` runs
`/bin/flynn-postgres-api task ...` as a plugin CLI job with
`FLYNN_PLUGIN_TOKEN`/`FLYNN_PLUGIN_URL`, and the API accepts the
controller-proxied job caller in `cmd/flynn-postgres-api/plugin_auth.go`
(`pluginJobAllowed`) only for the task routes on resources attached to the
job's app. `pluginapi.Reject` (flynn `pkg/pluginkit/pluginapi`) first checks
what the user who started the job may do on the app: `app:resources:read` for a
GET or a wait, else `app:resources:write`. A new task route needs a case there
and in `plugin_job_auth_test.go`; tasks call the API with `pluginapi.Do`. The check peeks only the small follow and
maintenance JSON bodies; it must not read any other body.

Unit tests are an in-memory state machine. Do not require a running Postgres.

`plugin-build` caches the `img/packages.sh` squashfs layer and Go’s compile
cache under `.plugin-build-cache/` so a Go-only image rebuild does not reinstall
Postgres packages.

```text
GOFLAGS='-mod=mod' go test ./...
```

## Bump the engine

The image is built from the engine files in `img/`. `script/test-engine-pins.sh` (part of `script/run-unit-tests` and CI, no network) fails when a pin is older than the minimum recorded in it, or when two files name different versions. This section is the same in every database plugin.

1. Take the newest patch release of the release line that the plugin ships, from the project's own site. A change of line (major or minor) is a decision for the user, also when the line is out of support.
2. Read the release notes of every version in between: security holes that a tenant can use, changes to data files, replication between the old and the new version in both directions, dumps, and work for the operator such as a reindex.
3. In `script/test-engine-pins.sh`, set the minimum to the new version if it closes a security hole. The test fails now.
4. Set the version and the digest in `img/fetch-engine.sh` and `img/packages.sh`. Take the digest from the project's official source, not from your own download, and compare it with a signature or a second official source. Do not commit a digest that you could not check.
5. Delete the old file in `img/` and run `img/fetch-engine.sh`. It checks the digest and splits files over 90 MiB.
6. Set the same version in the other places that the test names: `ENGINE_VERSION` in `flynn-plugin.json`, `version.go`, `start.sh`, `README.md` and this file. Instances report that version.
7. Build the image from `img/` for the old and the new version. A data directory of the old one must open with the new one, both must replicate in each direction, and a dump of the old one must restore.
8. Leave `image_version` in `flynn-plugin.json` as it is. It rises only when an action with `min_image_version` needs something that older images do not have.
9. Existing instances keep their engine until `<plugin>:maintenance`. Write in the README what else an operator must do.

Only for Postgres: a new minor release can break the extensions that `img/packages.sh` builds, so run their jobs and functions on the new image too. `img/timescaledb-2.17.2-pg16.16-jobs.patch` is there because every TimescaleDB job fails on 16.16 without it; its name holds both versions, so the image build stops until somebody decides if a new pair needs it. `SameEngineVersion` compares the major version: within it, maintenance refreshes the image through a streaming follower, and only another major version takes the logical path.

## Environment

Cluster, test, and CI steps are the `flynn-environment` skill in the sibling Flynn checkout: `../flynn/.cursor/skills/flynn-environment/SKILL.md`. Read it before booting VMs, running e2e, or pushing. This file stays the repo-specific contract.

## Tests come first

A behavior change or bug fix starts with a test that fails for the missing behavior. Run that test, then change the code until it and the rest of the unit tests pass.

## Shared helpers

The datastore delete guard (`pg:upgrade` after-drop and the orphan follower reap) is `flynn/pkg/datastoreguard` with `NewControllerSource` over the plugin's controller client, not a local `keepdata.go`. `shared_helpers_test.go` (`pkg/plugincheck.SharedHelperCopies`) fails if a copy of it or of the `flynn/pkg/appliancehttp` key helpers comes back. A fix to either belongs in Flynn, then bump the Flynn pin here. Postgres instances do not use `APPLIANCE_KEY` yet.

## Dashboard pages

`dashboard.resource` in `flynn-plugin.json` is what the cluster dashboard shows and offers for a resource. `internal/dashui/manifest_resource_test.go` checks its commands, variables and metric names against this plugin. Change `web/src/api/resourceEngines.json` in the dashboard repo too: it has a copy for plugins without the block.

Instances from an older plugin (NEW-75): maintenance adds missing limits and engine memory settings with `pluginkit.Backfill`, from `refreshIsolatedImagesOnly` (`live.go`). An instance that lacks them is not current. Give a new setting that every instance needs to `Backfill` in Flynn, not to one plugin. What a run could not do goes into `pluginkit.Refreshed`, so that the answer does not say `already current`. Only a follower that is no resource and no failover replica is the copy of a running swap (`swapCopies`, NEW-151). Tests: `backfill_test.go`.

Plugin image of a resource (NEW-99): `GET /version`, `pg:info` and the Overview page show it through `images()` (`upgrade.go`), which is `pluginkit.Images` in Flynn. The top-level `image_version` of `GET /version` is the engine version, not this. Tests: `image_status_test.go`.

## Dashboard SSO

SSO verification is `github.com/randy-girard/flynn/pkg/pluginui` called from `internal/dashui` (set `dashui.PluginName` to the manifest name; a test checks it). Tests that use `DASHBOARD_SSO_OPTIONAL=1` pass permissions in `X-Flynn-Dashboard-Permissions`; write checks refuse an empty set. Register state-changing routes with `wrapWrite` (a test enforces it).

The stylesheet and the buttons of the pages come from the same package (`pluginui.Style`, `AddLink`, `SubmitButton`, `Toolbar`, `Button`). Do not add CSS or a `<button>` without a class to this repo. `TestDashboardButtons` renders the pages and checks them with `pluginuitest.CheckButtons`. Add each new page to it.

Dashboard Destroy and Detach (Settings `action=delete` / `action=detach`; flynn's `pkg/pluginkit/dashres`, DATA-08, wired in `dashboard_lifecycle.go`) go through the controller as the dashboard user: `dashres.UserController(sess.ControllerToken)` (the SSO `controller_token`, else `X-Flynn-Access-Token`; `internal/dashui` copies it into the session), never the plugin's `CONTROLLER_KEY`, and no token is 401. Lookups still use the plugin's client (`appResources`). The plugin also checks the session first: Detach needs Manage or Admin (`dashres.CanManage`), Destroy needs Admin (`dashres.CanAdmin`), the owning app (`OwnedByApp`) and `confirm` set to the instance name, and a primary with followers is refused (`postgres.CanDeleteResource` / `followerApps`). Detach only unbinds an attached non-owner (`DeleteResourceApp`); the owner gets 409. Each action also unsets the attachment env, like `flynn env:unset`: Destroy on every attached app, and both Detach and Destroy keep a key that another add-on of the app provides (NEW-70). Tests (`dashres_test.go`) replace `dashres.UserController` with a fake for the token `user-token` and check the plugin's own client sees no writes. Remove on the Followers tab is the same Destroy (`dashRemoveFollower`, NEW-69). A follower that the plugin made by itself is no resource, so the app that owns its leader removes it, with the plugin's key.

- Failover watch (DATA-17): the lease loop only reads leader events and starts ticks. Work on an instance is a task (`instance_work.go`): one at a time per instance, in the slots `checks` (seconds), `promotes` or `copies` (new replicas). Call `t.moveTo` before slow work and `t.mayChange` before each change; a nil task is work without a lease. A copy that is not in use yet is marked in `h.replacing`, and the reaper does not run while one is made. `instance_work.go` has nothing about Postgres: move it to `flynn/pkg/pluginkit` when redis and mysql need it.
- Shared helpers (REF-PLUGINKIT): maintenance target parsing (`MAINTENANCE_AUTO`, `--all`/a name list), adopt (moving a replacement instance app onto the resource name, with RES-08 restart, rollback and TLS reissue), the instance topology log (`ResourceLog`) and the attached-env rule (`RejectAttachedEnvChange`, `EnvSetHandler` for `POST .../:id/env-set`: an attached key can be neither set nor unset until detach) are `flynn/pkg/pluginkit`. `shared_helpers_test.go` also fails on an `envguard.go`/`instance_log.go`, a copied function (`parseMaintenanceTargets`, `rewriteReleaseIdentity`, `buildResourceSyslog`, ...) or an `rfc6587` import. Fix them in Flynn and bump the pin.
- Shared helpers (REF-BACKUP): the scheduled tenant backup core (schedule and phase, failure backoff, per-host cap, object keys, `RunBackup`/`RunRestore`, retention, the `<plugin>-backup` discoverd lease loop, and the controller catalog and blobstore HTTP clients) is `flynn/pkg/tenantbackup` (`tenantbackup.Scheduler`, `NewHTTPStatus`, `NewHTTPBlobs`; tests use `tenantbackup/tenantbackuptest`). The plugin supplies only its `Policy` and `DumpClient`: a backup uses the primary that serves the resource's service name (`backupInstance`, `tenantbackup.ServingInstance`, read from the controller's releases), and any other follower or retired primary is `ErrFollower`; `pgcommand.go` keeps the `pg_dump`/`pg_restore` argv builders and `BackupPolicy` (`ValidDatabaseName`, catalog and templates ignored). Deprovision (`deleteResourceBackups`) calls `tenantbackup.DeleteNamedResourceBackups`, which answers after at most 5 seconds; the daily pass deletes what is left. The actions `export` and `import` (`app_copy.go`, for `flynn apps:export`) are `tenantbackup.Stream` over the same `DumpClient`, in a job of the app with the login of the app: give them no API route and no other login. What a new resource could not load fails the export (`notExportedSQL`), and what is left out is a `WARNING: ` line. The `TestServer...` tests run them on a real postgres 16 (`internal/pgtest`), which the Docker image of the tests has. `shared_helpers_test.go` also fails on a `backup_client.go`/`backup_schedule.go` or a copied backup function, type or constant (`RunBackup`, `BackupStatus`, `planBackupPass`, ...). Fix them in Flynn and bump the pin.
- The old primary of a promote or a failover (DATA-144, `cmd/flynn-postgres-api/deposed.go`): the switch writes `FLYNN_POSTGRES_DEPOSED` into its release (`postgres.Deposed`: the time, and only when the follower was shown to have every write, the system identifier, the timeline and the end of the WAL). The identifier and the timeline come from the old primary: its job writes them into its `InstanceRecord` at the clean stop, and `deposedNow` wants the follower to have the same and to be at that end, not past it (`postgres.ReplayedToEnd`). `fate` decides for the reaper and for `pg:info` alike, and removes it 7 days later only when nothing names it, it has not run since, and the serving primary's own timeline history starts after that end (`holds`, tested on real servers in `deposed_server_test.go`). Rules that a review added: a record counts only from a release that already had the role `deposed`; a job counts by `created_at`, measured from the oldest release with the same record, never by `updated_at` (a cluster update rewrites it); the proof is asked for before the date too, and an answer that cannot change reads `stays`; the reaper asks nothing before the date, and looks at the jobs once more after its mark. The removal deletes the old primary alone; what an upgrade put aside for it (`putAside`) keeps both, because nothing asks what that copy has. A new reason to remove must keep this rule: every question without an answer keeps the volume. Do not derive "the new primary has all data" from what releases say.
