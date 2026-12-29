# Flynn Postgres plugin

[![coverage](.github/badges/coverage.svg)](https://github.com/randy-girard/flynn-plugin-postgres/actions/workflows/ci.yml)

Tenant Postgres for Flynn. Each `flynn addons:create postgres` creates one
isolated instance: its own Flynn app, its own volume, and exactly one Postgres
node. It does not start a sirenia pair. `flynn addons:create postgres` returns
after the job is scheduled. The instance finishes `initdb` and registers in
discoverd in the background; check with `flynn pg:wait` or the dashboard.
`flynn addons:destroy` detaches immediately; the isolated instance is
destroyed in the background.

This is not the platform appliance. That appliance stays on
`postgres-api.discoverd` with provider name `platform-postgres` and is only for
system apps. This plugin registers provider `postgres` at
`postgres-plugin.discoverd`. `flynn addons:create postgres` hits the plugin.
Tenant env never receives the appliance superuser password.

## Install

```text
sudo flynn-host plugin:install postgres
sudo flynn-host plugin:install https://github.com/randy-girard/flynn-plugin-postgres.git
```

## Usage

```text
flynn addons:create postgres
flynn addons:create postgres --as ANALYTICS
flynn addons:create postgres --follow <resource>
flynn addons:create postgres --follow <resource> --runtime perf-l
flynn pg:follow <resource> --runtime perf-l
```

A follower without `--runtime` gets the leader's runtime, and a runtime that is not
published is refused. An older version of this plugin ignored the `--runtime` of
`pg:follow`, and the follower had the size of its leader. `flynn` refuses the
option there now; `addons:create --follow --runtime` works with every version.

`--unattached --follow` is allowed when the leader's controller resource is owned
by the account the controller stamps as `owner_account` (the account that will own
the new resource); otherwise the leader is "not found".

`--as ANALYTICS` sets `ANALYTICS_URL`. A new provision also sets
`DATABASE_URL` when the app does not already have it. Every provision and
attach sets `FLYNN_POSTGRESQL_<COLOR>_URL` unless `--as` names the attachment.
`--as AMBER` sets `FLYNN_POSTGRESQL_AMBER_URL`. Attaching an existing resource
does not set `DATABASE_URL`. The first logical database on
a new instance is a random alphanumeric name. The same resource can attach
to other apps under different names. Detach removes that one variable.
`flynn env:set` or `env:unset` of a key the attachment injects (its `*_URL`) is rejected until detach.

Inside one instance the owner can add databases and users. Those roles exist
only in that instance. Two resources do not share an app, volume, superuser,
or any credential that can read the other instance.

No database on an instance lets PUBLIC connect. `flynn pg:create`, the
dashboard Databases tab, and a restore that creates its database revoke
PUBLIC CONNECT right after `CREATE DATABASE` and grant CONNECT to the owner;
if the revoke fails the new database is dropped. A user added with a database
gets CONNECT on that database only. A database the app makes with its own SQL
starts with the Postgres default (PUBLIC may connect) until the instance next
starts: every start sweeps `pg_database`, revokes PUBLIC CONNECT on each
database, and grants CONNECT to its owner and the instance login. After a
crash the sweep waits (up to 10 minutes) while Postgres replays WAL and is not
yet accepting connections, instead of exiting and crash-looping.

`flynn-host postgres:availability` is `manual` or `system` for the whole cluster.
Hosted and self-hosted use the same values. `system` keeps one platform replica
per primary when another host can take the volume. That replica is not an
add-on. `manual` creates nothing extra. Add follower stays available in both
modes. Automatic failover of a user follower applies only while the setting is
`manual`. A cluster admin can set the same value on Cluster → Settings.
After a system failover, user followers stay read-only and keep following
`leader.<original>.discoverd`. A later failover keeps that same name.

Each instance claims `leader.<instance>.discoverd` itself when it starts (a
manual-leader discoverd service). A discoverd peer that has not yet replicated
the new service answers "not manual"; the instance retries that answer for up
to 15 seconds instead of running without a leader name.

A follower is a new resource, not an extra node. It copies the leader with
streaming replication and must run the same engine version. It is read-only.
A follower can only follow a resource owned by or attached to the requesting
app; another tenant's resource fails with "not found", and the controller
ignores a caller-supplied `app` or `tenant`.

Each follower gets its own login (`ro_<id>`, a name no other user can take),
different from the leader's app role (platform replicas and the temporary `pg:upgrade` copy are never attached
and have none). Apps attached to the follower get only that login in their `*_URL`. It
can read every table and sequence in `public` that the app role or a user from
the dashboard owns, now and later, and cannot write. Streaming replication copies the role table, so the
plugin creates this role on the leader before the follower's base backup; it
exists on both instances and is read-only on both. The grants cover the
databases the leader has when you follow, read from the leader itself, so a
database you dropped with plain SQL (`pg:psql -- -c 'DROP DATABASE ...'`) is
skipped. Databases and users that you create later in the dashboard are added
at once. Those that you create with plain SQL, and those from before this
change, are added by the next `pg:maintenance`. Other schemas are not covered:
grant those yourself. If the follow fails, its login is dropped from the leader
again. If the leader is unreachable (for example right after it starts or a
network blip on its host), the plugin retries for up to 60 seconds, then fails
`pg:follow` with a retryable 503 `service_unavailable`; run it again. The leader's app role stays
the follower's instance login and its replication login, but only in the
follower's own release: the tenant resource env has `FLYNN_POSTGRES_ROLE` and
`FLYNN_POSTGRES_LEADER`, never `FLYNN_POSTGRES_PRIMARY_URL`. Deleting the
follower drops its role from the leader (best effort; a leader that is down
never blocks the delete). The dashboard Users tab does not list or drop the
login of a follower that exists; one that was left on such a leader is listed,
and you can drop it. A
replacement follower (`pg:upgrade`, broken-follower replacement) keeps the
same login, so its apps' URLs keep working. If an
app does not deploy while a broken follower is replaced, both followers stay:
the resource names the new one, and the app keeps the old one until a later try
(after 5 minutes, then up to an hour apart, and at the next start of the plugin) deploys
it, also when the old one follows again. A follower created before this
change used the leader's app role login, and its apps' releases may still
carry `FLYNN_POSTGRES_PRIMARY_URL` (the leader's login). `pg:maintenance`
(and plugin start with `MAINTENANCE_AUTO=true`) repairs that once: it creates
the follower's own read-only login on the leader, moves the follower's
resource and each attached app's `*_URL` onto it, removes
`FLYNN_POSTGRES_PRIMARY_URL`/`POSTGRES_PRIMARY_URL` from the resource and
the app releases (only when the value points at the leader; a value you set
to another host stays), and deploys each changed app. The follower's own
instance release keeps its replication URL. Nothing in Flynn reads that key
from a tenant app; an app that used it for writes should use the leader's
own attachment (`DATABASE_URL`, or `flynn addons:attach <leader>`).

The follower's own login stays read-only for good. An app that has it keeps
its URL after an auto-failover or an unfollow: it can still read, and it
cannot write. Attach the promoted resource again
(`flynn addons:attach <resource>`) for a writable URL: the app gets it in a
second variable. A manual promote of a plain follower (below) moves the
follower's apps onto the writable login itself.

The writable login is the instance's app role. It owns the tables, so it has
the same rights as on the leader. After a promote or a failover it is the login
that the leader's apps already use. After `pg:unfollow` the leader still runs,
so the copy's app role gets a new password: the copy's login does not open the
leader, and the leader's login does not open the copy. The follower's login is
removed from the leader. An instance that an older plugin version promoted or
unfollowed still hands out the read-only login. Run `pg:promote <resource>`
(after a failover) or `pg:unfollow <resource>` (a copy) once more to repair it.
Neither restarts the job.

A follower cannot follow another follower. Its `--as` name does not replace
the leader URL.

`pg:promote <follower>` (the CLI, the API and the dashboard run the same
steps) is a switchover: the follower becomes the primary, the leader's apps
follow it, and the old primary is retired. It restarts the follower's job as
a primary; the release alone does not change the running process:

0. Read the roles, and the name the primary took over in a failover, from the
   instances' releases. Each API process has its own memory, and another one
   may have switched them. A promote whose primary another instance has
   replaced, or whose release cannot be read, is refused.
1. Read the primary's WAL position and wait up to 20 seconds for the
   follower to replay it. A follower that is still behind, not streaming,
   or already out of recovery is refused and nothing changes; run
   `pg:wait <follower>` first. A primary on an image from before clean stops
   were recorded is first restarted once on the current image, with the same
   data. If the primary cannot be read, the promote is refused unless you pass
   `--force` (below).
2. Stop the current primary (scale to 0 every release of it that has a job, also
   one whose host is lost, and wait for the job to exit). It shuts
   PostgreSQL down and records the WAL position of its shutdown checkpoint, the
   last thing it writes. The follower must replay past that position, so it has
   every write the primary acknowledged. Then the old primary is stamped
   `deposed`, so it cannot start again as a primary. The leader's apps cannot
   write from here until step 5 deploys them.
3. Restart the follower's job with role `primary`. `start.sh` turns
   `standby.signal` into `recovery.signal`, so PostgreSQL replays all that the
   follower has received and begins a new timeline. It takes no client before
   that. A job that is killed in between goes on with it at its next start: the
   file `.flynn-promotes` stays until the server takes writes. The
   instance itself checks that it accepts a write (a temp table dropped at
   commit, never a tenant table), records that, and only then registers with
   discoverd. The plugin waits up to 5 minutes for the record. Tenants that use
   every connection do not get in the way.
4. Only then record the new roles and update the resource env. The old
   primary's other followers replicate from the promoted one.
5. Plain follower: rewrite the old primary's resource rows to the promoted
   host (the leader's app role login, which replication copied) and the
   promoted resource's own attachments onto that writable login, deploy
   each attached app, and wait for each deploy. The JSON result's
   `Rewritten` lists each app that got a new release and the URLs and hosts that
   changed in it, and `pg:promote` prints their keys (never the URLs). A key that
   only the resource offers is not among them. When you run a promote again to
   finish it, the list also has the apps that the first try moved. In an app's release only values on
   the old primary's host, and the `FLYNN_POSTGRES*` markers that name it,
   change. `PG*` and `POSTGRES_*` variables you set yourself stay as they are.

If anything in 4 or 5 fails, the promote does the rest and says what is left;
run `pg:promote <follower>` again to finish. Any API process can finish it, also
after a restart: it finds the retired primary by its release
(`FLYNN_POSTGRES_ROLE=deposed`, `FLYNN_POSTGRES_LEADER`), checks that the promoted
one takes writes, and does the steps that are not done yet. While an app deploy
still runs, promote says so and does not count the app as moved.

The promote stores what it is doing on the instance's app before it stops
anything. When the API process dies in the middle, another one finishes or
undoes it within a minute or so, and `pg:promote` again does that first. A
promote that an older plugin version left half done has no such record: promote
again is refused, because it may still run in the other process. Retry in a
minute, and if it is still refused pass `--force`, which finishes it.

If step 2 or 3 fails, the follower goes back to its previous configuration as a
follower and the old primary is started again on its own release; the error
says so. A promoted auto-failover follower claims the old primary's
discoverd name instead of step 5, so `DATABASE_URL`
(`leader.<original>.discoverd`) keeps working, the user followers are
restarted against it, and a replacement replica is created. The resource that had
the old primary, and its `FLYNN_POSTGRES`, then name the promoted instance, so
`pg:info`, a backup and the dashboard find the one that serves, also after more
failovers. The apps of an auto-failover follower's own resource use the name of that
follower. When it was promoted and a second failover replaces it, nobody serves that
name. Within about a minute the watch moves these apps to the name that the new primary
serves, which deploys them. An app whose deploy fails is tried again after 10 minutes,
then after twice as long each time, up to once a day. `pg:promote <primary>` tries at
once. When a follower is
replaced, only the apps attached to that follower move to the replacement,
never apps on a name its primary serves. The retired old
primary stays stopped with its volume (role `deposed`). The plugin removes it
7 days later when the new primary was shown to have all its data; see
[The old primary](#the-old-primary-after-a-promote-or-a-failover). Before that it
goes with the add-on that names it or with the primary that replaced it, whichever
is destroyed first; see [Destroy](#destroy-after-a-promote-or-an-upgrade).

`--force` goes on without the proof of steps 1 and 2: writes the follower has
not received are lost, and the plugin logs that. It is for a primary that is
gone or hangs. A primary that answers is still read first, and a follower that
is behind it is refused. A primary with no free connection counts as one that does
not answer. The command ends with a `WARNING` when nothing shows that the new primary has
every write, and when another follower had more; the JSON result has it in `Warning`.

The plugin promotes the replica of the availability `system` itself, and `pg:promote` is
refused for it. When its primary is lost for good and the plugin does not promote it, for
example because it is behind, `--force` does. It has no resource, so the job of an app may
not name it. A cluster admin runs the command, with the name from the log of the plugin:
`flynn -a postgres-plugin run /bin/flynn-postgres-api task promote <replica> --force`. It is
refused while the primary answers and has all the data of the replica.

A primary that runs while the controller lists its job as down cannot be stopped.
As long as it answers the plugin, or the follower is connected to it, `pg:promote`,
also with `--force`, and the switch of `pg:upgrade` are refused, and nothing changes:
look at `flynn-host` on its host, or switch that host off and try again after 2 minutes.

Automatic failover (`--auto-failover`, availability `manual`; platform
replicas in `system`) runs the same steps when the primary job has been gone
for 30 seconds, with one change: the primary cannot be read, so the follower
must have replayed one of these positions:

- the shutdown checkpoint, when the primary recorded a clean stop (for example
  a drained host). Nothing acknowledged is lost;
- else the WAL position that an API process read last, at most 30 seconds before
  the primary stopped. Both processes read it every 5 seconds, by a connection for
  replication (`IDENTIFY_SYSTEM`), which the app cannot use up. They store it in
  discoverd (the metadata of the service `postgres-failover`, one write for all
  primaries) about every 20 seconds while the primary runs, and each process once
  more when it gets no answer. So a process that starts later has it too, for
  example after `plugin:update`, or when the host of the primary took both
  processes with it. A stored one does not count when another job of the primary
  ran after it. Replication is asynchronous, unless you turn on
  [synchronous replication](#synchronous-replication), so writes after that position can be
  lost: normally those of the last seconds, at most of the last 30. When the
  network of the host fails first and the host is lost later, apps on that host can
  still write, and the API processes do not see it. Those writes are lost too. They are
  those of about 20 seconds, because the primary then stops itself (see below). On an
  image from before that it can be up to about 4 minutes.

Before the follower starts as the primary it has to replay all WAL that it received. When the
primary was killed, that can end in a part of a record, for example during a bulk load. Postgres
never replays such a part, and drops it at the promote. The plugin goes on when the replay stands
still at the same place in two looks a second apart, the follower receives nothing, and its
startup process waits for more WAL (`wait_event` `RecoveryWalStream` or
`RecoveryRetrieveRetryInterval`). A replay that is slow, paused, delayed or held up by a query has
another wait event: the promote waits for it for up to 20 seconds, and is refused then. When the
part of the record is hundreds of MB long, postgres reads it again and again, and the promote can be
refused for a minute or two. Run it again then; the watch does that by itself. The
database role needs `pg_monitor` for this. The plugin gives it to each new database. One from
before October 2026 can lack it: such a promote is refused there.

The watch compares its clock with the one of the controller's database. When that one is
more than 5 seconds behind and the API process that watches has just restarted, the stored
position can look newer than the end of the primary and does not count. Nothing is promoted
then, and the log says so. The same goes for a clock that is more than a minute behind,
and for one that jumped ahead since the last answer of the primary: it was set, or the
machine was paused, and nobody knows for how long.
Keep the clocks of the hosts in step (NTP). When discoverd was away, the watch waits for
15 seconds before a failover: the other API process can still have to say that the primary
runs.

When the controller saw the job of the primary end, it knows when the primary
stopped. It does not when it gave up the host, because the power is off or
`flynn-host` does not answer. It lists the jobs of such a host as down after 15 to
131 seconds, and the primary can still run there. So the plugin goes on to ask the
primary itself, by its name and at its last address:

- While it answers one of the API processes, nothing is promoted, and the log says
  `the primary still runs, and the controller lists its job as down`. Look at
  `flynn-host` on that host, or switch that host off. When that process ends, its
  last answer counts for 2 more minutes.
- When it answers none of them, it counts as stopped at the first question without
  an answer. When both processes ended with the host, the next one must ask within
  4 minutes after the stored position. The follower must have lost its connection to
  the primary too. After a power failure it can take 60 seconds until it notices
  (`wal_receiver_timeout`). Right before the failover stops the primary, the plugin
  asks it once more.
- When the host comes back at that moment, the primary can run and take writes until
  it is stopped. The failover is undone then, the primary starts again, and the log says
  `failover promote failed` with `it ran again before it was stopped`.
- Nothing is promoted when the controller lists the job as down more than 4 minutes
  after the last answer of the primary, for example because the controller was away
  itself. The primary can have run in that time. The log says `no sighting of the running
  primary`. Bring the host back, or use `pg:promote --force`.

When the host of the primary is lost, the scheduler makes a new job that waits for the
volume there. `flynn ps` lists it as `pending` or `blocked`, without a host. It does not
count as a job that runs. The failover ends it, so the old primary does not start when its
host is back. When a failover target waits for over a minute while its primary does not
run, the log says why, once for each reason: `failover target has waited for over a minute`.

A host that is cut off from the plugin, from discoverd and from the follower looks
the same as one without power. So a primary that has a follower stops itself (DATA-138):

- The process in its job asks discoverd every 2 seconds. When discoverd has no leader, it
  looks for new replies of the followers; each sends one at least every 10 seconds. Every
  follower has to be there, because each can be promoted.
- A follower connects with the name of its app (`application_name` in `pg_stat_replication`), and
  only that connection counts for it. A replica that you made yourself does not take its place
  (DATA-153). A follower on an older image has no name (`walreceiver`), and an older primary counts
  only such ones. So a follower gives its name only if its primary said in its record that it counts
  names (`counts_names`), and says so in its own (`named`). For one that does not, one connection
  without a name counts, which can still be a foreign one. That ends when both have the current
  image and the follower has started after its primary.
- After 20 seconds without an answer it stops postgres. That ends all sessions, and no
  commit is acknowledged after it. What was acknowledged is on its volume.
- When discoverd has a leader again and nothing was promoted, postgres starts again in the
  same job. Otherwise it stays stopped, the scheduler ends the job, and the volume stays.
  The plugin makes a new follower of the new primary, as after every failover.
- A primary without a follower goes on. The plugin writes the names of the followers into
  the record of the primary within 10 seconds after a follow, an unfollow or a destroy.
- The primary writes back which names it has read (`knows`). It stops itself only for those.
  So the failover does not promote a follower that is not among them: when the primary was cut
  off before it read the name, it goes on, and there would be two primaries. The log says it
  once, and `pg:info` in `cut_off`. When you are sure that the host is off, use
  `pg:promote --force`. That says it when the old primary can still run.
- When only discoverd is away, also in the whole cluster, a primary whose followers are all
  connected goes on. One whose follower is stopped or is copied at that moment stops, and
  starts when discoverd is back.
- The time that the host sleeps counts. A primary that wakes up later than 20 seconds stops
  within a tenth of a second. A write in that moment, for example one that ran when the host
  fell asleep, can still be acknowledged. It is lost when a follower was promoted
  meanwhile. If a hypervisor pauses a machine and its clock with it, the primary cannot know
  that. It stops at its next question to discoverd, about 2 seconds after the machine goes on.

A failover, or a `pg:promote --force`, whose primary nobody can stop tells the primary to
stop, in its record in discoverd. It then waits until the primary says that it has, or until the
follower has said for 32 seconds that it receives nothing. So the failover of a lost host takes
half a minute longer. While the follower does not answer, nobody knows whether it still
receives, and then the primary goes on. A failover gives up after about a minute of that, and the
watch tries again. A forced promote goes on after half a minute and says it. A primary that was
stopped or that ended by itself is not waited for.

**A cut can lose acknowledged writes.** Replication is asynchronous by default. What an app on the host that
is cut off writes in the up to 22 seconds before the stop was acknowledged to that app, and
is only on the old primary. The failover needs only the position that the plugin read last,
before the cut. It cannot know of the later writes, so it does not refuse: it promotes the
follower without them, and nothing copies them later. The volume of the old primary keeps
them. When nothing is promoted, for example because the network is back within a minute,
nothing is lost. Only [synchronous replication](#synchronous-replication) rules the loss out. It
is off by default.

After a failover that can have lost writes, the log of the instance (event P13) and `pg:info`, in
the line `failover`, say what: `writes that <old primary> acknowledged after <time> (WAL position
<position>) can be missing. Its volume <id> keeps them`. The time is when the plugin read that
position, and the new primary has everything up to it. Each failover that led to the primary has
its line, until its old primary is destroyed. There is none when the old primary had shut down
cleanly, or when an older version of the plugin did the failover. The API process writes it into
the release of the old primary (`FLYNN_POSTGRES_LOST_AFTER`) before the follower starts as the
primary.

An instance on an image from before this does not stop itself, until `pg:maintenance`.
`pg:info` says it in the line `cut_off`, and also when the primary did it last.

A primary that takes connections and answers no question of the plugin, for example
because it is overloaded, runs and can take writes. So its last position gets old: when it
did that for more than 30 seconds before its host was lost, nothing is promoted. Use
`pg:promote --force` then.

A primary in a crash loop has a job for most of the time, and never counts as down.
Its follower is promoted when all of this is true (`pluginkit.Sightings.CrashFailover`):

- its one job waits for the next start (`pending`) and has `restarts` of 3 or more. The
  scheduler counts the ends without a run of 5 minutes in between, and not those of a
  scale, a deploy or a periodic restart. The first five restarts follow at once, so the
  job waits only after that. A controller that gives no `restarts` never has a crash loop;
- no API process got a position from it for 2 minutes, and the lease holder has asked
  for that long;
- one release of the app has a job or a formation, and no deploy of it runs. No process
  has the lock of the primary or of the follower (a stored switch counts too);
- the follower has the last position that a process read. It must be from one of the runs
  that the scheduler counted, and at most 30 seconds older than the end of that run. When
  the primary recorded a clean stop and postgres has not started since, that position
  counts.

Then the promote runs as above. Right before the primary is stopped the plugin asks it
once more, and after that it takes the last position again, because the next run can have
begun in between. When the follower lacks that one, the primary is started again.

What the primary acknowledged after that position can be lost: up to 30 seconds of that
run, and what it took in later runs that were too short for a sample.

There is one such try in an hour (app metadata `flynn-crash-failover` on the primary and
on the follower). After it a crash loop only leads to a line in the log, and to
`crash_loop` in `pg:info`: the cause is likely in the data or in a setting.

These are left out: a primary that gives a position in each short run, one that answered
in a later run and did not say its position because it was overloaded, and one whose
job stays up without an answer. Promote by hand with `pg:promote --force`.

A follower that is behind, or neither position, leaves everything
as it is and is logged once; promote by hand with `pg:promote --force` (for the replica of
the availability `system`, a cluster admin runs it: the log has the command). Each check also loads the
followers from the controller, so the lease holder promotes or replaces a follower
that the other process created, or that is older than the last start of the plugin. A follower of a primary with
no running job, or one whose job is younger than two minutes, is never
replaced as broken. A follower that was away while the primary wrote more than it
keeps for followers (1 GB of WAL) can never go on: it answers reads, and its data
stay old. It is replaced when it has had no connection for 10 minutes to a primary
that answers. One that is connected and waits, because it cannot change to the timeline of a
promoted primary, counts as not connected. The 10 minutes start anew while it still replays WAL from its own volume, as
it does after a restart, and when another process gets the lease. The new follower can be cut
off too, and each copy reads the whole primary. So the next copy comes 20 minutes after the
last new follower got its place at the earliest, then 40 minutes, and so on up to 6 hours. A
follower that stays for a day ends this count (app metadata `flynn-postgres-copies`). A
primary that stops answering for 30 seconds ends the wait for the copy
of a replacement, so the old follower can be promoted by hand. The new follower stays then,
because it can have the better copy, and a later check goes on with it (app metadata
`flynn-postgres-replaces-follower`). The replacement replica is owned by the tenant that owns
the resource (not the instance app), and destroying it clears the primary's
pending replica in its release, so neither process makes another. The lease
holder looks after the primaries side by side: a follower that is being copied,
or a server that does not answer, does not delay the failover of another
primary, and one instance never has two of these jobs at a time. A process that
loses the lease stops before its next change, and the next holder goes on from
there; only a failover that has already stopped the old primary is finished.
One controller request of the API may take 30 seconds, and one SQL statement a
minute. Host
fits for `flynn-avoid-host-ids` count only the jobs the scheduler counts
toward `flynn-max-processes` (not system apps), and are reused for 5 seconds
at most on either process; an error is never reused.

Running `pg:promote` or `pg:unfollow` again
after it finished is a no-op, also on the API process that did not run it
(it records the release and the server it finds). One upgrade, promote,
failover or unfollow runs per database at a time, across both API processes
(a lock in discoverd); a second one is refused and changes nothing. For an
upgrade that is the switch to the copy, and later the moment in which a new
follower takes the place of an old one, not the hours in which they copy. A
process that loses its lock, or discoverd, stops at the next step.

Each API process keeps its own list of instances. `pg:info`,
`addons:create --follow`, `addons:destroy`, and creating or dropping a database
or a user first read the instance's role, leader and login from its release;
the first three also read its followers from the controller. So they give the
same answer on both processes. If the controller does not answer, they fail
with a retryable 503 and change nothing. A destroyed follower stops blocking its
leader at once, while the controller still deletes its app. The failover check
brings the lists of both processes up to date every 5 seconds. Once a minute the
lease holder also stops a retired primary that still has a job or a formation on
any of its releases, so a host that comes back does not start it as a second
primary.

### Synchronous replication

```text
flynn pg:sync <resource> on
flynn pg:sync <resource> off
flynn pg:sync <resource>
```

It is an option of one database, and off by default. With `on` the primary says OK to a commit
only when the follower that a failover promotes has it on its disk. So a failover, also after a cut
of the network, loses no write that an app got an OK for. The third form shows the state, and so does
the line `synchronous` of `pg:info`.

What it costs:

- Each commit takes at least one round trip to the other host, and a write to its disk. Many
  connections that write at the same time share that, one connection does not.
- **Writes pause while that follower is down or cut off.** They go on by themselves when it is
  back. `pg:info` says since when writes wait, and why. When the network is cut without a word, it
  can take 15 seconds until it says so.
- Reads go on, but not of what a waiting statement has locked. An `ALTER TABLE` that waits keeps its
  table, so a `SELECT` on that table waits too. A `VACUUM FULL` of the whole database that waits can
  stop every new connection to it. `off` ends both, and so does a new follower.
- Writes also pause for the restart of the follower: `pg:maintenance`, a deploy of it, a drain of its
  host. `pg:upgrade` pauses them for its switch, and for a moment when the new copy of the follower
  takes the place of the old one. Until then the old one confirms. When it cannot go on with the new
  primary, writes wait for the whole copy.
- **When you destroy that follower, writes wait until there is another one.** Turn the option off
  first.
- **After a failover or a `pg:promote`, writes wait until the new primary has a follower with a whole
  copy.** The option goes with the database, and the new primary has no follower at first. With
  availability `system` the platform makes the next one by itself. With `manual`, add one:
  `pg:follow <resource> --auto-failover`. The copy of a big database takes long: 100 GB at 100 MB per
  second are about 17 minutes. When you would rather write without a second copy for that time,
  turn the option off, and on again later.
- A new follower can start before its own login is complete, because the statements that wait have the
  locks or the connections for that. Apps can log in to it some seconds after the wait has ended.
- A write that waits keeps its connection, also when its client has gone. The 20 connections of an
  app can all be in use soon, and then its reads fail too. A new follower does not need one of them.

`off` ends the wait at once, also when the follower is gone. The writes that waited get their OK. It
also ends an `on` that still waits for its follower.

`on` needs a follower that a failover promotes: one made with `--auto-failover`, or the platform
replica with availability `system`. It must run on another host and have caught up. Else the command
says what is missing, and the option stays off. Both must have the current image, so run
`pg:maintenance` first after an update of the plugin. Only that one follower confirms commits, by its
name. Any other follower or client of the replication protocol never does. When the follower is
replaced, the new one confirms as soon as it has its copy, also when the old one is still there but
does not answer.

The option stays through a restart, `pg:maintenance`, `pg:upgrade`, a promote and a failover. The
plugin keeps it in the record of each instance in discoverd, and each primary keeps it in its data
directory too, so a primary that cannot reach discoverd does not write without its follower.
**Before you go back to an older version of the plugin, turn it off:** the older one does not know the
option and cannot turn it off. A database whose own release goes back to an older image runs without
it: commits do not wait there. `pg:promote` refuses a follower on such an image while the option is on:
run `pg:maintenance` first. With `--force` it promotes that one all the same, and says that the option is
off on the new primary. After an older image the option stays off, also after `pg:maintenance`: turn it
on again.

What an app must know:

- **A statement that is cancelled while it waits is not undone.** Postgres says OK then, with the
  warning `canceling wait for synchronous replication due to user request`. The row is on the primary,
  and maybe not on the follower. This comes from Ctrl-C in `psql` and from drivers that cancel a query
  at their own timeout. An app that must be sure treats this warning as "not known".
- `statement_timeout` does not end the wait.
- When the connection breaks during the wait, or the primary stops, the client gets an error and no
  OK. The row can be there later all the same, as with each commit whose answer was lost.
- Other connections see a row only after its commit was confirmed.
- A session can opt out with `SET synchronous_commit = local`. Its writes do not wait, and a failover
  can lose them.

The plugin's own changes must not hang while writes wait, so they use `synchronous_commit = local`:
the rights and extensions that each start sets again, and roles and passwords. Creating
a database, creating or dropping a user, and a restore are refused while writes wait. Else the
plugin waits up to 10 seconds until the follower has the change, and gives an error when it has not. Backups
read only and do not wait. The rows that `pg:restore` writes wait as those of an app do. So do those of
`flynn apps:import`, when the database that it loads has the option on. A new one has not.

A failover goes only to the follower that had every confirmed commit. While that is not sure, for
example because the option was turned on but no follower had caught up yet, nothing is promoted by
itself. The follower must also have all WAL that the primary was last seen with. Writes that waited are
a part of that, although no app got an OK for them. So when a primary is lost while writes wait, it can
be that nothing is promoted by itself, and the log of the plugin says `behind the primary's last
sighting`. In both cases `pg:promote <follower> --force` still works, and says what can be missing.

### Destroy after a promote or an upgrade

After a promote or a failover two resources can need one instance: its own, and
the one of the old primary whose apps or name it took over. The instance goes
with the last of them. Until then a destroyed resource is noted on the instance's
app (`flynn-destroyed-resources`). A DELETE that is sent again counts once. When
the note cannot be saved, or an instance cannot be marked, the destroy fails with
a retryable 503 and deletes nothing. An app that has the name of an instance and is
not a system app (`flynn-system-app=true`) belongs to a tenant: the destroy fails,
and changes nothing. The dashboard's Remove takes a follower only:
it refuses an instance that was promoted since the page was loaded. The controller
has to show the user the resource, with the user's own token, before anything is
deleted.

An app can have the instance in a variable that a destroy does not take away: a
copied URL in an app that is not attached, or a variable that you made yourself
(`DB_HOST`). Flynn deletes no database that an app names, so the destroy is refused
then (409), and nothing is deleted, no backup either. The answer has the app and the
variables, or says that it is an app of another account. Take the variables away,
then destroy the resource again. An app that is being deleted does not count.

A failover does not delete the old primary: its volume can have writes that the
follower did not get. The new primary serves both names, so the resource that it
had as a follower can be destroyed first, and the URLs of the old one keep
working. The old primary goes with the add-on that names it or with the new primary,
whichever is first. Until then a failover leaves one stopped instance with
its volume, for 7 days when the new primary was shown to have all its data, and
else until somebody removes it; see
[The old primary](#the-old-primary-after-a-promote-or-a-failover).

An add-on stays while an app would lose the database with it. After a promote or
a failover the add-ons of the old primary and of the new one lead to one
instance, and the CLI and the dashboard take the URLs of a destroyed add-on from
the apps. An app that has both keeps them, unless it still uses the name of the
old primary. For any other app the destroy is refused with a 409. It names the
app, the variables and the instance, and the commands that give the app the URL
of another add-on: `flynn addons:attach`, or `flynn env:set` for a URL that you
made yourself, for example for another database. Where `env:set` refuses the
variable, the command is `flynn release:update`. A URL of your own keeps its
login and its path. Run those, then destroy again. An app that no longer needs
the database can detach the other add-on after that. When no command helps, the
answer says to keep the add-on. The deletion of the app itself is not refused:
the controller marks the app first (`flynn-controller.deleting`). An older
controller sets no mark: its first attempt fails with this text, and the next
one, a few seconds later, goes through.

Destroying an instance also deletes the primaries that it retired in promotes,
the ones that those retired, and what upgrades of any of them put aside
(`<name>-retired1`), the oldest first: the controller does not delete an instance
that another one's release still names. A platform replica goes with its primary;
any other follower keeps it, and the destroy is refused. The instance's app gets
the metadata `flynn-postgres-deleting`, and from then on no request finds it.
When it is still there after 10 minutes, the watch asks the controller again,
also for the retired primaries of a database that an older version of the plugin
destroyed.

`pg:unfollow` restarts the follower as a standalone writable copy (on a
new timeline, no `primary_conninfo`), checks it accepts a write, and only
then records it; if the check fails it stays a follower. The upstream keeps
running, and the copy no longer receives its writes. Then the copy's app role
gets its own password, and the resource hands out that login. If that part
fails the command says so; run `pg:unfollow` again to finish it. A follower with changes that
its primary lacks is refused, and so is one that waits for a new copy after a failover or a
promote ("A primary that lost its data").

There is no in-place resize or upgrade. `flynn pg:upgrade` (and dashboard
Upgrade) copies the primary, switches to the copy, then recreates each
follower against it. The primary serves while the copy is made. The switch:

1. Wait up to 2 minutes until the copy has replayed the primary's WAL position.
2. Stop the primary and prove that the copy has every write, as in step 2 of a
   promote.
3. Rename the old app to `<name>-retired1`, stamp it `deposed`, and restart the
   copy as a primary under the original name.
4. Wait up to 5 minutes until it accepted a write and recorded that. Clients can
   find it only after that.

If a step fails, the names go back, the old primary is started again, and the
task fails with the reason. The copy is deleted only when the old primary
accepts writes again and has the data of the copy. From the moment the new primary is open to clients it
stays, because they may have written to it: when an app then does not deploy, or
a follower cannot be recreated, the rest still runs, and the task fails and
names each problem.

While the new followers copy, the old ones still follow the new primary, and you
can use them. The upgrade does not replace a follower that you unfollow or
destroy meanwhile, and keeps an unfollowed copy with its writes. When you
promote one, or a failover goes to one, the upgrade stops there: the task fails
and says to run `pg:upgrade` for that instance, which can still be on the image
from before. Until a new follower has its place the old one stays what a failover
promotes.

### The old primary after a promote or a failover

A promote and a failover leave the old primary stopped, with its volume. 7 days later the
plugin removes its app and its volume, when all of this is true. Every doubt keeps it.

- The switch showed that the new primary had every write: the old primary had shut down and
  its job had written which data it had (the system identifier and the timeline, from
  `pg_controldata`), and the follower had the same data and had replayed the last thing that
  the old primary wrote, and nothing after it. That is so after `pg:promote` without `--force`,
  and after a failover from a primary that had shut down, for example on a host that was
  drained. A follower that is further than that end did not follow this run of the primary:
  the primary came back on an empty or an older volume, and what it took there is only there.
- Its server has not started since, and its app has no job and got none since. A job counts
  when the controller made it after the switch, whenever it ran.
- No upgrade put a copy aside for it (`<old>-retired1`) that is still there. The plugin removes
  such a copy only while the instance is a primary, so the copy stays, and the old primary with it.
- Nothing names it: no follower and no older primary (the release of each names the one that it
  follows, or that took its place), no add-on, and no app in a variable. The name that the new
  primary serves after a failover does not count. The add-on that the old primary first had
  names the new primary after the switch, so it keeps nothing.
- The primary that serves now runs, has the same data (the system identifier), and its own
  history says that it went on from the end of the old primary. A primary that came back with
  an empty or an older volume does not say that, and the old one stays while that is so.

It stays until somebody removes it when the switch could not show that the new primary had
every write. Its volume can then have writes that nobody else has:

- after a failover from a primary that was killed, or lost with its host. That is so with
  [synchronous replication](#synchronous-replication) too: a write that waited for its
  follower got no OK, and can still be on that volume;
- after `pg:promote --force` that went on without the proof;
- after a promote or a failover by a version of the plugin from before this, or from a primary
  whose image is from before this: its job does not write which data it had;
- when the primary had come back on another volume than the one that its follower followed;
- when the follower gave no connection for replication in the moment of the switch, so that
  nobody could compare its data. The log of the plugin says that.

`pg:info` of the database has a line `old_primary` for each one, also for those of earlier
failovers, and so has `pg:info` of the old primary itself:

| The line says | What it means |
| --- | --- |
| `<old> is removed with its volume after 2027-01-04 10:00 UTC` | Nothing keeps it now: `pg:info` has asked all that the removal asks, also the primary that serves. The first pass after that time asks again and removes it, within about a minute |
| `<old> stays: it can have writes that <new> lacks, ...` | Nothing showed that the new primary had every write. It stays until you remove it |
| `<old> stays: the plugin did not record whether <new> had all its data ...` | An older version of the plugin replaced it, or you took the variable away. It stays until you remove it |
| `<old> stays: <instance> names it ...` | A follower still follows it, or it took the place of an older primary that is still there. Destroy that follower; the older primary goes first |
| `<old> stays: the add-on <id> names it ...` | After a second failover the add-on that the middle primary had as a follower finds its database only through it. It goes with that add-on |
| `<old> stays: its add-on <id> does not name <new> ...` | The promote did not get to its end. `pg:promote <new>` again finishes it |
| `<old> stays: an upgrade put <copy> aside for it ...` | The old primary had been upgraded in the week before it was replaced, or the plugin could not show that the upgraded one had the data of `<copy>`. `<copy>` (`<old>-retired1`) has its data from before that upgrade, and the plugin does not know whether anybody else has them. Both stay. When you do not need the copy, a cluster admin removes it with `flynn -a <copy> apps:destroy`; the old primary then goes by itself when its 7 days are over |
| `<old> stays: the app <app> names it in its env` | A variable that you made, or a copied URL, in an app of the accounts of the database: the operator, and those that it is attached to. Take it away. An app of another account with a copied URL does not keep the old primary, and after a failover, where the new primary serves the old name, no variable does. The old primary serves nobody in any case |
| `<old> stays: it has a job ...`, `it had the job <id> after it was replaced`, `its server started again ...` | Somebody started it, or its host came back with a job. The plugin stops such a job within a minute, but the volume can have changed, so it stays until you remove it |
| `<old> stays: <new> has other data ...`, `<new> does not have all its data ...` | The primary that serves has another system identifier, or its history does not say that it went on from the end of the old one: it came back on an empty or an older volume, or its image begins no timeline. That server does not change its answer, so the line has no date, also before the 7 days are over. It stays as long as that one serves: when a primary that has the data takes over later, the old one goes |
| `<old> is due for removal since <time>, and waits: <why>` | The primary that serves does not run, does not answer or is in recovery, or a promote or an upgrade of it is not finished. The next pass, a minute later, looks again |

The 7 days count from the switch, by the clock of the host on which the API process of the plugin
ran then, and end by the clock of the host of the process that removes it. Keep the clocks of the
hosts in step (NTP): a clock that is a day ahead takes a day away. A restored backup of the
controller does not shorten them: the time is in the release of the old primary, and the primary
that serves is asked for its data, not the controller.

To keep an old primary for longer, take the variable away. It then stays until you remove it:

```text
flynn -a <old primary> env:unset FLYNN_POSTGRES_DEPOSED
```

To remove one by hand, also one that stays, mark it. The plugin deletes it within about a minute,
with its volume, with what an upgrade put aside for it, and with older primaries that only it
replaced and no add-on names. The controller still refuses while a follower or an app names it:

```text
flynn -a <old primary> meta:set flynn-postgres-deleting=now
```

The mark also deletes one that can have writes that the new primary lacks, and they are gone then.
After a failover the line `failover` of `pg:info` says which volume keeps them.

What replication does not carry is only on the old volume after every switch, also after a clean
one: the rows of unlogged tables. The plugin cannot see them. Copy them before the 7 days are
over, or take the variable away.

Two API processes do not get in each other's way: only the one that has the lease of the failover
watch looks, it decides again under the lock of the instance, which a promote and a destroy take
too, and the app is marked before it is deleted. After the mark the plugin asks once more for its
jobs: when one has started in that moment, it takes its mark away, and the old primary stays. A
mark that you set is never taken away. When a deletion fails in the middle, the watch asks the
controller again after 10 minutes.

### A primary that lost its data

A primary whose host was lost can come back with an empty volume. Its follower has the only
copy of the data then. `initdb` gives each new database another system identifier, and every
copy keeps the one of its primary. So a follower and a primary with different identifiers
have different data. A primary with the same identifier that is behind what the follower
has replayed lost changes, for example because its volume is an older one.

Such a primary writes on, and its position passes that of the follower. It still lacks the
changes. So while it is behind, the plugin notes on the app of the follower that this had
more (app metadata `flynn-postgres-ahead`), and the follower counts as the last copy as long
as the note is there. The plugin removes the note when the follower replays again what the
primary writes, for example after the primary got its own volume back. It writes the note
only when it sees both servers while the primary is behind. It looks every 5 seconds, and
compares a connected follower with its primary once for each connection, and again every 5
minutes: postgres can send WAL to a follower that is ahead of it.

The changes that only such a follower has are safe only while its server runs. Postgres
writes the WAL that the primary sends over the last WAL segment of the follower, and the
next start replays it. After that a part of the changes, or all of them, are gone, or the
server does not start any more. So:

1. Dump the follower before anything restarts it: `pg:dump <follower>`. This is the one
   follower that `pg:dump` accepts. `pg:restore` refuses it as any other follower.
2. To use the copy, run `pg:promote --force <follower>`. It restarts the follower. Then
   compare it with the dump. The follower does not have what the primary wrote since it
   came back. The other followers of that primary get a new copy. When the promote fails, the
   old primary runs again and the follower stays stopped: as a follower it would lose the
   changes. Its volume keeps them. Run the command again to use them.
3. To give the changes up, remove the follower and add a new one. That deletes the dump too:
   it belongs to the resource of the follower.

The plugin does not restart a follower with this note. `pg:maintenance` and an update of the
plugin leave it on its image and say so, `pg:upgrade` and `pg:unfollow` are refused, and a
promote or a failover to another follower records the new primary but does not restart it. A
reboot or a loss of its host, a crash of its server, and a deploy or a scale of its app do
restart it.
When it replays the WAL of the primary after such a restart, it can have a mix of the data of
both. The note stays then, no failover goes to it, and the page does not say that the primary
is protected: remove it and add a new one. A follower that starts on a new, empty volume
copies its primary, and loses the note.

The platform replica of a primary can have such a note too. No app can name it, so a cluster
admin does this: `pg_dump` from `leader.<replica>.discoverd`, then
`flynn -a postgres-plugin run /bin/flynn-postgres-api task promote <replica> --force`. To
give it up: `flynn -a <replica> apps:destroy`. The plugin makes a new one.

A failover or a promote is another case. A second follower can have more than the promoted
one, and what only it had is lost with the failover. The promoted server begins a new timeline,
so postgres does not let such a follower go on: it keeps its own data, can be read, and gets
nothing new (state `waiting` in `pg_stat_wal_receiver`, or no connection). That holds also when its
processes are killed: each start of postgres by its job reads in its WAL whether it had more. So a
follower has `restart_after_crash=off`. When one of its processes crashes, postgres ends, and the
job starts it again after a few seconds. A primary recovers by itself. All other followers
change to the new timeline by themselves. A server on an image from before this stays on its
timeline when it is promoted. There postgres would let such a follower connect, and after a restart
it would follow with a mix of the data of both. So the plugin compares the followers while no primary runs, after
the old one stopped and before the new one starts. It takes what a follower has received, also
when it has not replayed that yet. A part of a record at the end is not more, when the promoted
one has a part of that record too. The plugin asks all followers at the same time, for 4 seconds
at most. The comparison is stored with the switch, so another API process that finishes the
promote has it too.

A follower on an image from before this can follow a server that began a new timeline. But its
data directory still names the old one until its server saves that, about 5 minutes later at the
latest, or at its next clean stop. If its processes were killed before that, and it was then
started as a primary, postgres would take the old timeline, and all since the last promote would
be lost. So `pg:promote`, also with `--force`, `pg:unfollow` and a failover wait: a command says
that nothing was changed and that you can run it again then, and a failover goes on by itself. The
log says `has changed to a new timeline and has not saved that yet`. A follower on the current
image has no such gap, so run `pg:maintenance` after an update of the plugin.

The release of a follower that had more says so: `FLYNN_POSTGRES_HAD_MORE` has the position of
the promoted follower and its own. The plugin does not restart it, no failover goes to it, and
`pg:promote` refuses it without `--force`. After 10 minutes a new copy of the data replaces it,
also when it is connected and when the primary writes nothing. What it had more counts as given
up. `pg:unfollow` refuses it until then, because it can have a mix of the data. When the new primary
loses other data later, the follower stays as described above. When the controller cannot write
that release, the switch stays stored until it can, and the watch or `pg:promote` again finishes it.
Until then `pg:upgrade` and `pg:maintenance` are refused. The error names the follower: to remove it
ends the wait too.

A follower that did not answer in that time can have had more, and nobody can find out later. For
example, its host is lost with that of the primary, or it has just started and still replays the WAL
on its disk. It is treated the same: its release has 0 as its own position, and it gets a new copy,
maybe without need. When no job of it is up, it starts for the new primary at once. Until the new
copy is there it does not count as healthy. When it comes back with more data than the new primary
has, it gets no new copy: it stays like any follower that can have the only copy of changes (see
above), and `pg:upgrade` is refused until the user promotes or removes it. A follower whose first
copy has not ended has nothing to lose, and starts again for the new primary as usual.

`pg:upgrade` and `pg:maintenance` are refused for a primary with an empty volume and for one
that lacks changes of a follower, and nothing is changed. They are also refused while the
primary or a follower cannot be read: start such a follower or remove it, and try again. A
follower that is still being made does not count.

The copy that an upgrade or a replacement makes need not run for this. Its app has a note
(meta `flynn-postgres-copy`) of what the primary had when the copy began. When the copy is
complete, before the switch, and when it stays after a failure, the note gets what the copy
itself has. So when the new image crashes, the copy is deleted if the
primary still has that data, and the next upgrade is not refused. The note counts only for
the first release of the copy. A copy without a note that counts, for example one that an
older plugin made or one that got another primary, stays while it cannot be read. When the
primary has all the data, a cluster admin can remove the copy with
`flynn -a <copy> apps:destroy`. It is no resource, so nobody else can.

The plugin asks again before it deletes an instance that no user asked to delete: a follower
that it replaces, the copy of an upgrade that failed, an unused copy, and the old primary of
an upgrade. What can be the last copy stays, and the task or the plugin's log says so.

### The task of an upgrade

The command follows the task in the API process that runs it (the leader of
`postgres-plugin`), also after the switch. `pg:maintenance` does the same. Only that
process knows the task. If it restarts, the command fails and the task is gone; see
below what happens to the switch. If only another process becomes the leader, the
command fails too (403), but the task goes on.

The Followers page of the dashboard shows a running upgrade, and why the last one
failed. Each API process knows only its own upgrades, so after a failure the page
can be without the reason; the log of the instance always has it (P15 to P17).

### When a switch stops in the middle

An upgrade, promote, failover or unfollow stores what it is about to do on the
app (meta `flynn-switch`) before the first step. If its API process dies, or
loses the controller, the process that holds the failover lease ends it: it
looks every 5 seconds and can start when the lock of the dead process expired
(10 seconds). It goes back to the old primary, unless the new one was already
open (after a failover: already started); then it finishes the switch. As long as the switch
runs or is stored, the instances of it cannot be removed. As long as it can still be undone, automatic
failover leaves that database alone. `pg:promote` and `pg:unfollow` of an
instance that is part of it end it first. A new follower that was taking the
place of an old one stays if it runs; else the old one starts again.

When the new primary serves and only the rest fails, for example the deploy of
an app, the plugin tries that again for 2 minutes. Then it gives up and says so
in the instance's log and as the dashboard event **Switch not finished** (P23),
with the reason and the command that does the rest. If the new primary fails in
that time, automatic failover replaces it as always, and what is left of the
first switch goes to its successor.

| What you see | What to do |
| --- | --- |
| The error says `rolled back` or `the old primary serves again` | Nothing. Fix the reason and run it again |
| The error says `the plugin finishes or undoes it as soon as it can` | Wait for `settled an unfinished switch` in the plugin log. `an unfinished switch cannot be settled yet` names what is in the way, for example a controller that does not answer |
| `an earlier switch of <name> is not finished, and cannot be ended yet`, or the same for `a change of the follower <name>` | The message ends with the reason, for example a primary that does not answer or an app that does not deploy. Fix that. The plugin tries it again by itself; the command can be repeated after that. `pg:promote --force <name>` starts a new primary that hangs again, and `--force` with one of its followers replaces it |
| `did not shut down cleanly in time` | The primary was killed before its shutdown checkpoint (it has 17 seconds for that), so its last writes may be only on its volume. It was started again. Retry when it writes less. `pg:promote --force` accepts the loss |
| The event **Switch not finished**, or `event#switch-unfinished` in the log | The new primary serves, but apps can still be on the old one. Fix the reason and run the command that it names |
| `the old primary is not back` | The copy is kept. Start the old primary (`flynn -a <name> ps`, `flynn -a <name> log`). Do not delete the copy before that: it can be the only one that starts |
| `failover target not promoted: the primary still runs` in the plugin log | Repair `flynn-host` on the primary's host, or switch that host off. The apps still write to the old primary, and `pg:promote --force` is refused too |
| `the primary is in a crash loop, and its follower is not promoted` | The line has the reason. Look at `flynn -a <primary> log` for why it ends. `pg:promote --force <follower>` promotes without the proof that the follower has every write |
| `failover target has waited for over a minute` | The line has the reason, for example a job of the primary that does not end, or an upgrade that is not complete |
| `failover target not promoted` with another reason | Bring the primary's host back. If it is lost: `pg:promote --force <follower>` |

A replica that already ran as a primary when its promotion was undone has WAL of
its own. It gets `FLYNN_POSTGRES_RESEED` in its release and copies the primary
again when that answers with the same database (`system_identifier`); until then its old
files stay. A primary that came back on an empty volume has another database, so the log of
the follower says that, and the follower waits: it can have the only copy.

A follower copies its primary into `/data/.flynn-copy`. When `pg_basebackup` has ended well
it renames that to `/data/.flynn-copied` and moves the files to `/data`, `PG_VERSION` last.
When its job is killed in the moves, the next start goes on with them, also while the
primary is away. So it does when `/data/.flynn-copy` has a `backup_manifest`: `pg_basebackup`
writes that file when all others are on the disk. When the job is killed before that, the
next start copies again. It deletes what is there only after the primary has answered, with
the same `system_identifier` when there is a `global/pg_control`. Until then its log says
`waiting for the primary`.

Any other follower of a primary that came back empty keeps its data, also over a restart,
and does not replicate. Its log says `database system identifier differs between the primary
and standby`. `pg:promote --force <follower>` makes it the primary.

The retired app stays stopped with its data for 7 days, then the plugin deletes
it, but only while the app that has its name now is a primary that accepts a
write and has data with the same system identifier. The upgrade notes that identifier on
the old app before the switch (app metadata `flynn-postgres-data`), and does not start the
switch when it cannot. An app without it, which an older version of the plugin put aside,
stays. Destroying the resource deletes it too, and a cluster admin can free its
disk earlier with `flynn -a <name>-retired1 apps:destroy`. Scaling it up does
not start PostgreSQL (role `deposed`). An image refresh (`pg:maintenance`)
switches in the same way, and deletes the old primary at the end instead, when the
new one still has what the old one had.

A new follower takes over the old follower's name and is scaled back up to its
original process count; if that switch fails, both apps are restored to their
previous names and scale.
Runtime sizing is a name string; an upgrade of a custom-sized instance keeps its CPU and memory (from the old release).
The old primary is deleted only when no other app still points at it, checked
by the shared `flynn/pkg/datastoreguard` (also used by the orphan follower
cleanup): an app counts when it belongs to the instance's owner account or
is attached to a resource that points at the instance. Another tenant's env
that merely names the instance does not keep it.
That cleanup deletes, 30 minutes after it was made, the copy that a failed upgrade
left. A platform replica stays as long as its primary, also when the availability is
`manual` again.

The colon form (`flynn pg:psql`) is canonical. The space form (`flynn pg psql`)
is a fallback.

| Command | Purpose |
| --- | --- |
| `flynn pg` / `pg:list` | List attached instances |
| `flynn pg:info` | Show leader, followers, lag, plugin image, and attached apps |
| `flynn pg:create <name>` | Create a logical database on this instance |
| `flynn pg:follow [--runtime <name>] [--auto-failover]` | Create a streaming read-only follower |
| `flynn pg:wait` | Print live copy progress and block until follower lag is zero |
| `flynn pg:promote [--force] <follower>` | Switchover: refuse unless the follower has the primary's position, stop and retire the primary, restart the follower as the primary, verify it accepts a write, then move the primary's apps to it (`--force`: the primary cannot be read, or lacks changes that the follower has; unreceived writes are lost) |
| `flynn pg:unfollow <follower>` | Restart the follower as a standalone writable copy, verify it accepts a write, and give it its own writable login. Attach the resource again for a writable URL. Refused for a follower with changes that its primary lacks (use `pg:promote --force`), and while a follower waits for a new copy after a promote |
| `flynn pg:upgrade` | Follow, wait with live progress, promote, then recreate followers |
| `flynn pg:dump` | When remote object storage is configured, write each logical database there and print the timestamp. While the cluster blobstore is still the built-in store, the dashboard Backup tab downloads and restores a file instead. Pass the instance name when the app has more than one Postgres resource. A follower is refused, except one that has [changes that its primary lost](#a-primary-that-lost-its-data) |
| `flynn pg:backups [<resource>]` | List backup timestamps. Pass the instance name when the app has more than one Postgres resource |
| `flynn pg:restore [<timestamp>]` | Restore the newest listed timestamp, or the one you name. Pass the instance name before the timestamp when the app has more than one Postgres resource |
| `flynn pg:psql` | Open psql against this instance |

The dashboard pages (overview, metrics, databases, users, backup, follow) are
served by this plugin. A signed-in app sees only its own instances, and every dashboard action that
names an instance (settings destroy and detach, replication, users,
databases, progress) resolves it only among that app's own resources; naming
another app's instance is refused.

`dashboard.resource` in `flynn-plugin.json` tells the dashboard what to say and
offer for a Postgres resource: names, commands, tabs, metrics and alerts. The fields
are in Flynn's `docs/content/plugins.md`. A change there needs no change in the
dashboard, except in its copy for plugins without the block
(`web/src/api/resourceEngines.json`).

The Settings tab destroys or detaches a resource through the controller as
the signed-in user (the SSO token's controller token, else the dashboard
proxy's `X-Flynn-Access-Token`; never the plugin's `CONTROLLER_KEY`, and with
no user token it answers 401), like `flynn addons:destroy` and
`addons:detach`, so the controller applies its own checks too.
**Destroy** (`action=delete`) is offered to the app that owns the resource: it
needs Admin on the app and `confirm` set to the instance name, deletes the
resource (`DELETE /providers/postgres/resources/<id>`, which deprovisions it
for every attached app) and removes its env from the app. A non-owner gets
403, a missing or wrong `confirm` 400, and a primary that still has followers
409. **Detach** (`action=detach`) is offered to an app attached to another
app's resource: it needs Manage or Admin, unbinds this app
(`DELETE /providers/postgres/resources/<id>/apps/<app>`) and removes the
attachment env from it; the instance keeps running for its owner. The owning
app cannot Detach (409). The Metrics
tab charts samples the API posts once a minute
(`active_connections`, `db_size_bytes`, `index_size_bytes`, cache hit rates, `xact_commit`,
`replay_lag_seconds`, `slow_query_count`, and related series). The dashboard
stores every posted series over time so Metrics charts and **Add alert**
threshold previews share the same history. Slow queries
from `pg_stat_statements` (falling back to long-running `pg_stat_activity`
rows) live on the Slow queries tab. **Add alert** on Metrics (and the app
Alerts page) can watch those series when this plugin is installed.

The API sleeps until each minute boundary, collects every instance, and posts
one sample per controller resource to each app the resource is attached to
and to the instance app. `timestamp` is that minute (UTC) and `resource_id` is
the controller resource UUID. An instance with no controller resource posts to
its own app with the instance ID. A failed scrape posts only
`errors=1` and `service_available=0`. Dashboard page views do not post
samples. Both API replicas may post; the dashboard keeps one sample per minute.

### TLS

Each instance has its own private CA. At provision the API issues a server
certificate for `leader.<instance>.discoverd` (and `<instance>.discoverd`,
`localhost`) and stores `POSTGRES_TLS_CA_CERT`, `POSTGRES_TLS_SERVER_CERT` and
`POSTGRES_TLS_SERVER_KEY` on the instance app's release. `start.sh` runs
`flynn-postgres install-tls /data` on every start, so a follower replaces the
files its `pg_basebackup` copied from the primary. The CA key is not kept.

An instance takes connections from other hosts only with TLS. `start.sh` writes the
whole `pg_hba.conf` at every start, with `hostssl` rules for clients and for
replication. Only the unix socket and the loopback address inside the job work without
TLS. A client that asks for a connection without it gets
`no pg_hba.conf entry for host "…", user "…", database "…", no encryption`. It does not
matter whether it connects from an app or through an exposed route
(`addons:expose` offers only `--tls-mode passthrough`).

The plugin's own connections (dashboard queries, dump and restore, metrics,
scheduled backups, and the replica checks behind failover) use
`sslmode=verify-full` with that instance's CA as `sslrootcert`, so the server
must present a certificate from that CA that names the dialed host. Tenant
`DATABASE_URL` values keep `sslmode=require`: the app has no CA to check with. An
instance whose release has no `POSTGRES_TLS_CA_CERT` (created before this change) keeps
its self-signed certificate and is reached with `sslmode=require`; `pg:maintenance`
replaces it with an instance that has a CA. Whether a CA exists is read from the
controller release, never from the network.

A follower gets the CA of its primary in its release (`FLYNN_POSTGRES_PRIMARY_CA_CERT`, and
in `FLYNN_POSTGRES_PRIMARY_CA_OF` whose CA it is). Its base backup and its WAL stream use
`sslmode=verify-ca` with it. They do not check the name: after a failover the new primary
also answers to the name of the old one, and no other server has a certificate from this CA.
`FLYNN_POSTGRES_PRIMARY_URL` has `sslmode=require`, which an older image also understands.
Without a CA for its current primary a follower uses that, never less.

An upgrade gives the certificate of the old primary to the new one, because the followers
verify it until each has its new copy. A certificate that ends within a year is replaced.

#### Clients without TLS

An instance starts to refuse clients without TLS when it first starts on an image that has
these rules. That is at its next `pg:maintenance` or `pg:upgrade`, or earlier when a
follower that is on such an image already is promoted. An update of the plugin alone
changes nothing for a running instance.

There is no way back: the rules are in a file on the volume. An instance that goes back to an
older image keeps refusing these clients, although `pg:info` says `tls not required` then.

`flynn pg:info` says `tls required` or `tls not required until pg:maintenance`. In the
second case it also names the clients that are connected without TLS at that moment, with
login, address and application name. `pg:maintenance` and `pg:upgrade` name them too when they
start. They do not wait for you to change them. A client that is not connected just then is
not in the list.

URLs from the plugin have `sslmode=require` and need no change. What breaks:

- a URL that you wrote yourself with `sslmode=disable`,
- a driver that uses no TLS unless you ask for it, when its URL has no `sslmode`: `pg` and
  `postgres` for Node.js. libpq (`psql`, psycopg, `pg` for Ruby) and asyncpg use TLS without being
  asked,
- a route from before with `--tls-mode terminate`. The router then talks to Postgres without TLS.
  Remove it with `addons:unexpose` and make it again.

Put `sslmode=require` in the URL, or turn TLS on in the options of the driver. Do this before
the maintenance: it works with the old image too. `pg` for Node.js also checks the
certificate when it sees `sslmode=require`, and the app does not have the CA. Add
`uselibpqcompat=true` to that URL, or set `ssl: { rejectUnauthorized: false }`. Both encrypt
without a check of the server.

Those connections never put the instance password on a command line. Every
`psql`, `pg_dump` and `pg_restore` the plugin API runs gets the URL without
its password and the password in `PGPASSWORD`, and error text is redacted.
A new follower's `pg_basebackup` (`start.sh`) gets the primary URL without its
password too, with the password in `PGPASSWORD`. `flynn pg:psql` does the
same: the Flynn CLI moves the `DATABASE_URL` password into `PGPASSWORD`, so the
job's argv and its "started with command" log line carry no password.
The dashboard dump and restore target the instance's first database, with the
same `pg_restore` flags as a scheduled restore (below); an instance with no database of its own (only the catalog
`postgres`) has nothing to dump or restore from the dashboard.
The dump is streamed while `pg_dump` runs; if it fails halfway, the browser
reports a failed download and the API log has the reason. A restore reads the
whole upload to `/tmp` first (a volume of the API job, not memory), refuses
more than 512 MiB with 413, and once started runs to its end, also when the
browser tab is closed. While a backup of the instance runs, it
is refused with 409, and no backup starts before it has ended.

### Instance metrics endpoint

Every instance release has `FLYNN_METRICS_PORT=9180`. The postgres job serves
`GET /metrics/log` on that port (9180 when unset). The response is
`200 text/plain` with one line, collected on request with a 1.5 s timeout.
Keys that fail to collect are omitted. One query runs at a time, and Postgres ends
it after 1.5 s. While a statement of the app holds a lock that the query needs, for
example a `TRUNCATE` that waits for a follower, the line says
`sample#service-available=0`. The port is not a release process port
and tenant jobs cannot reach it; flynn-host and the plugin API can.
`GET /disk` on it answers `{"total": <bytes>, "free": <bytes>}` for the data
volume.

```text
flynn-postgres source=postgresql-harbor-12345 addon=res-abc sample#service-available=1 sample#db_size=1024bytes sample#tables=3 sample#active-connections=2 sample#index-cache-hit-rate=0.99000
```

The job does not print its own periodic sample line. Once a minute, on the
minute, flynn-host requests that line and writes one `metrics ...` system line
to the instance app log: the container metrics fields followed by the
`flynn-postgres` fields above. If the request fails, the line has container
fields only.

```text
flynn -a postgresql-harbor-12345 log | grep metrics
```

Cluster `flynn-host backup` does **not** include tenant instance volumes
(`pg_dumpall` is the platform appliance only). Use the dashboard Backup page
or `flynn pg:dump` / `flynn pg:restore` against this instance. Scheduled dumps run once a day, at a fixed time of day per resource (a hash of the resource id). A dump that finishes late does not move the next run: it is due again at the same time the next day, and a dump older than 25 hours is retried at once. After a failed dump the next scheduled try waits for a backoff measured from the failure time: 5 minutes at first, doubling with the time spent failing, up to 6 hours. A database whose name is not a plain identifier is skipped and listed as `skipped` in the dump response and the scheduler log; the other databases are still dumped. The instance login is a member of `pg_read_all_data`, so the dump reads tables owned by every database user.

The backup reads the primary that serves the resource's name, with that
instance's own credentials. After an auto-failover that is the promoted
replica, and the resource keeps its backups. A follower, and an old primary
retired by a promotion, is refused: back up the primary. A follower that has
[changes that its primary lost](#a-primary-that-lost-its-data) can be dumped with
`pg:dump <follower>`. The daily schedule does not do that.

A backup and a restore from a backup of one resource exclude each other: while
one runs, the other is refused. After a promotion two resources can name one
instance. A restore of one holds the backups of the other too. Destroying the resource deletes its backups; the daily schedule
deletes what could not be deleted then.

A restore runs in one transaction per database: if it fails, that database
stays as it was before the restore. Until it commits, queries on the restored
tables wait. The dump's `GRANT`s run after that, one by one: a grant to a role
that no longer exists (a removed follower's login, a dropped user) is skipped.
Any other refused privilege is logged; the restore goes on and counts as done.
When the app uses all connections of the instance login, the `GRANT`s wait up to
a minute for one; after that the restore fails and says that only the data is
back. The databases after that one in the same `pg:restore` are then not restored.
Every follower's login gets its read access again, also in a database that the
restore had to create. Users created after the dump keep their access through
the database's default privileges, but not in a database that the restore had
to create.

That transaction needs room on the data volume for the old and the new data at
once. The API asks the instance for its free space (`GET /disk` on the metrics
port) before and during the restore, and stops it when less than a tenth of the
volume, at most 1 GiB, is left. The database is then as it was; a database that
the restore had to create stays, empty. An instance that
does not answer is asked five times before the restore is refused. Drop the tables
that the dump replaces, or restore into a larger instance. A restore that
deadlocks with a running app starts again, up to five times in all.

Two kinds of instances get a restore without the transaction, and a warning in
the API log. An error then leaves the database half restored, and says so:

- An instance that has not run `pg:maintenance` since the plugin has this check:
  it does not report its free space.
- A database with more tables than one transaction can lock. An instance made by
  an older plugin locks about 700 tables, and a new one
  (`max_locks_per_transaction = 1024`) more than 4000. An old one gets the higher
  value with `pg:maintenance` or `pg:upgrade`, see below.

A follower with a lower `max_locks_per_transaction` than its primary stops replaying. So
the followers get 1024 first: each one that starts on the current image has it. The primary
gets it when all its followers have it: in the switch of an upgrade when they already do, else
in one more restart at the end. Its clients lose their connections in that restart. When a
follower was not replaced, or does not answer, the primary stays as it is, and the next
`pg:maintenance` tries again. Its answer says why it could not, and the log of the plugin
says it for an upgrade. A follower
that is promoted before that runs with the old value, because the other followers can still
have that one. The plugin does not restart a primary for this by itself.

A restore (dashboard file or `pg:restore`) skips the dump's `EXTENSION` entries
and their comments. Every instance database gets `uuid-ossp`, `pgcrypto` and
`pg_stat_statements` from the OS `postgres` role, so the instance login can
neither drop them (`--clean`) nor comment on them, and `--exit-on-error` would
stop the restore at the first one. Each skipped extension is created with
`CREATE EXTENSION IF NOT EXISTS` first, in the schema that it has in the source (a
no-op when the database has it). One that the login may not create fails the restore
only if a restored object needs it, and the error then names it.
The restore spools the dump to a temporary file, because it reads the table of
contents before the data.

### Postgres in an app export

`flynn apps:export` includes a Postgres resource with every database in it, and
`flynn apps:import` loads them into the new resource of the new app. Flynn runs the
actions `export` and `import` of `flynn-plugin.json` for this. They are not
commands of `flynn pg`.

- Both run in a job of the app with the login in the app's URL, and call no route
  of the plugin's API. A database or a table that this login cannot read fails the
  export with the name of the database. `--skip-databases` then exports the app
  without the resource.
- The login has 20 connections, and the export needs one of them. It waits up to a
  minute for one and then fails: scale the app to 0 for the export if it never gives
  one back.
- A follower is not exported, because a copy of it would not follow anything. Use
  `addons:create postgres --follow` in the new app.
- The database in the URL is loaded into the one in the new URL. The others keep
  their names. The export fails for a database whose name is not letters, digits
  and underscores.
- The export also fails, before it writes anything, for what the login of a new
  resource could not load. It names what it found: an extension that only an
  administrator can create or that keeps its own data in tables (TimescaleDB), a
  function in a language such as C, an event trigger, a publication of all tables or
  of a schema, a subscription, or a policy for a named user. Drop what the app does
  not need, or export with `--skip-databases` and have an administrator copy the
  database. A table with `FORCE ROW LEVEL SECURITY` also fails the export: its owner
  does not see every row.
- The main database of a new instance has the extensions `pgcrypto` and `uuid-ossp` in
  `public`, and an app can neither move nor drop them there. The export fails when that
  database has one of them in another schema, or a function of its own in `public` with
  the name and arguments of one of theirs. If the app renamed the schema `public`,
  rename or drop the one that it made in its place, then give the old one its name
  back (`ALTER SCHEMA ... RENAME TO public`). If the app made the extension itself,
  change what uses it, then drop it and create it in `public`. Give a function of its
  own another name.
- A database keeps its encoding, collation and settings (`ALTER DATABASE ... SET`).
  The main database of a new instance exists before the import, so it keeps the
  collation that it has: the import warns when the source had another one, and
  indexes and `ORDER BY` can then differ. It also warns about a setting that only an
  administrator can make.
- The import waits up to 10 minutes for the new instance. It refuses a database
  that has a table, a type, a function, a large object or a schema of its own, and
  checks all of them before it loads the first.
- Users, their passwords and their settings are not in the export, which warns when
  there are any. The app's login owns everything in the copy and may do what it might
  in the source: a `REVOKE` from it and `ALTER DEFAULT PRIVILEGES` are kept. A `GRANT`
  to a user that is not there is skipped with a warning.
- Not in the copy: privileges on the database itself (`REVOKE TEMPORARY ON DATABASE`)
  and a comment on an extension.
- The import job writes the dump of a database to its `/data` volume before it loads
  it. That volume has 20 GiB, so a database whose dump is larger cannot be imported.
- The new instance has the default runtime. An app job cannot read the free disk
  space of the instance, so an import that is too large fills the volume, and
  postgres stops. Then delete the new app and its resource.

### Plugin CLI jobs and tenants

`flynn-plugin.json` sets `cli.job_token`. `flynn pg:info`, `pg:create`,
`pg:follow`, `pg:wait`, `pg:promote`, `pg:unfollow`, `pg:upgrade`,
`pg:maintenance`, `pg:dump`, `pg:backups` and `pg:restore` run
`/bin/flynn-postgres-api task ...` on your app in the plugin's current image
with a token the controller mints for that one job (`FLYNN_PLUGIN_TOKEN`); the
task calls the API through the controller (`FLYNN_PLUGIN_URL`) and never holds
the plugin's key. The API accepts that caller (`pkg/pluginjob`) only for the
task routes and only on the postgres resources attached to the job's app: a
follower only for that app, and maintenance only for a list of those
resources, not `--all`. The user who started the job needs `app:resources:read`
on the app to look (`pg:info`, `pg:wait`, `pg:backups`) and
`app:resources:write` for everything else. `pg:psql` runs in the resource's image, which the
controller picks. So an app owner who is not a cluster admin can run all of
these; no pg action reads `${resource.X}`, so none needs the instance's own
release. `flynn-host pg:maintenance` and the provider, attach, env and admin
routes still need the plugin key. See Flynn's [plugin docs](https://github.com/randy-girard/flynn/blob/main/docs/content/plugins.md#plugin-cli-jobs).

### Running maintenance

Run it after each update of the plugin. An instance keeps its old image until then, so a
fix in the image, also one for security, does not reach it before. Images from before
December 2026 can show a password of the instance in the arguments of a process on its host. Maintenance does not change the passwords of an instance. To replace
them, make a new resource and copy the data into it.

`flynn pg:maintenance [--all] [<instances>]` upgrades the resources attached
to the current app (with one, the name is optional) and `flynn-host
pg:maintenance <name>|<list>|--all` any resource on the cluster. Both run
`/bin/flynn-postgres-api task maintenance` in the plugin's current image: the
`flynn` form on your app (the plugin app itself is a datastore app, where
one-off jobs are refused) as a plugin CLI job, the `flynn-host` form on
`postgres-plugin` with the plugin API key. A resource that is already current is reported and left
running. `flynn-*-api` refuses any subcommand it does not know (exit 2) instead
of starting the API server.

Run maintenance after every plugin update, also when the engine version stays
the same. `plugin:update` does not touch running instances, and fixes in the
code around the engine come with the image.

Where `flynn pg:info` says `tls not required until pg:maintenance`, the instance refuses clients
without TLS after it. See [Clients without TLS](#clients-without-tls) first.

Images of plugin releases up to v20261126.0.0 put the URL of the primary, with
its password, in the arguments of `pg_basebackup` while a new follower copies.
The host's process list shows it. Maintenance ends this, but it does not change
a password. If someone may have seen one, make a new resource and move the data
there.

#### Resources made by an older plugin

`pg:maintenance` also adds what such a resource lacks. A resource that lacks
something is not `already current`, even on the current image.

- The CPU and memory limits of its database runtime, and `shared_buffers` and
  `effective_cache_size` (`FLYNN_DB_SHARED_BUFFERS`,
  `FLYNN_DB_EFFECTIVE_CACHE_SIZE`) for that memory. The runtime was not
  recorded, so it is the one published runtime with the disk size of the volume,
  otherwise `small`.

Only what is missing is added. Limits from `flynn -a <instance> limit:set` and
settings in the instance's own env stay, and no limit gets lower. The app
runtime `small` (`limit:runtime`) counts as no limits, because the controller
gives it to every process without limits.

When an instance is not brought up to date, the answer says why, for example
because the runtimes could not be read. Run maintenance again then.
`already current` means that nothing is left to do.

A primary on an older image is replaced by a new follower, also when one of its
other followers is on the current image already. When an earlier run left such a
new follower behind, the answer names it, and no other one is made. The plugin
removes it 30 minutes after it was made, unless something uses it or it can have the only
copy of the data. Run maintenance again then. When it stays and its data are not needed, a
cluster admin can remove it with `flynn -a <copy> apps:destroy`.

A follower is stopped and started again on the new image. When the controller does
not start it there, it runs on its old image again and the answer says why. When the
plugin itself stops in between, its next start or the other plugin process ends the
restart, on the new image if that was started already.

### Engine version

The image ships PostgreSQL 16.16. `flynn pg:info` and the dashboard show the
version that an instance runs; one from before full versions were recorded
shows `16`. `plugin:update` does not touch running instances: they keep their
engine until you run `flynn-host pg:maintenance <name>|<list>|--all` (with
`MAINTENANCE_AUTO=true` the plugin does this when it starts). Within major
version 16, maintenance starts a streaming follower on the new image, moves
the primary role to it (writes wait during the switch) and then moves the
other followers. Run it soon after an update that raises the version: those
releases close holes that any user with the instance's password can use.
Custom-format dumps (`pg:dump`, `pg:backups`) restore between these releases
in both directions. A plain SQL dump that you make with the new `pg_dump` has a
`\restrict` line, where an older `psql` with `ON_ERROR_STOP=1` stops.

After an instance moves from an older release to 16.16:

- Rebuild the indexes that old bugs can have damaged. Without that, a query
  can miss rows. Run this in every database (`flynn pg:psql`), then run the
  statements that it prints:

  ```sql
  SELECT DISTINCT format('REINDEX INDEX CONCURRENTLY %s;', i.indexrelid::regclass)
  FROM pg_index i JOIN pg_opclass o ON o.oid = ANY (i.indclass)
  WHERE o.opcname IN ('bpchar_ops', 'bpchar_pattern_ops', 'gist_trgm_ops',
    'gist_float4_ops', 'gist_float8_ops', 'numeric_minmax_multi_ops')
    AND i.indrelid >= 16384;
  ```

- `pgp_sym_decrypt` and `pgp_pub_decrypt` of pgcrypto refuse data that an old
  version stored without real encryption, because OpenSSL lacks the cipher that
  was asked for. Read it with the option `ignore-cipher-failure=1` and encrypt
  it again.
- Logical replication slots can use only the output plugins `pgoutput` and
  `test_decoding`.

The `image` line of `flynn pg:info` and the Overview page in the dashboard show
the plugin image version of an instance and whether it needs maintenance:
`1 (current)`, `1 (needs maintenance)`, or `unversioned (needs maintenance)`
for an image from before image versions. `GET /version` has the same as
`plugin_image_version` and `needs_maintenance`. It is `-`, and left out of
`GET /version`, when it cannot be read.

### Volume size

The `/data` volume is sized from the database runtime's disk (`--runtime`, default `small`; see `flynn-host db-runtime`), or from a raw `--disk` when a cluster admin has run `flynn-host db-runtime:allow-custom`. A raw disk sent without that switch is rejected by the provider too, not only by the CLI. A follower gets its own runtime's disk or its leader's volume size, whichever is larger, so a replica always has room for the leader's data. The size is the volume's ZFS refquota, set when the volume is created. Existing volumes keep their size: instances created before this have the 20 GiB host default. There is no in-place resize.

#### A full volume

With no room left, writes fail with `No space left on device`, and the server can stop at its next
checkpoint. A copy from it fails too, so `pg:maintenance` and `pg:follow` fail, on each image. A
cluster admin can make the volume bigger, without a new image. A promote needs 20 MB on the volume of
the follower, for the first file of its new timeline. With less its server does not start, the log
says so, and the promote goes back. So do this first there too:

```
flynn -a <instance> volume      # the ID, HOST and SIZE of its volume
# on that host:
sudo zfs get refquota,available flynn-default/data/<volume ID>
sudo zfs set refquota=<a few GB more than now> flynn-default/data/<volume ID>
```

Writes work at once, and a server that stopped works at its next start. A new instance gets a
volume of the size from before (`flynn volume` goes on to show that one). So move to a bigger one:

```
flynn pg:follow <resource> --runtime <a bigger one>
flynn pg:wait <follower>
flynn pg:promote <follower>
```

The pool is `flynn-default` unless the hosts were started with `--zpool-name`, and it needs that
much room free (`zpool list`).

### CPU and memory

The instance job's CPU and memory limits (`processes.postgres.resources` on
the instance app's release) come from the database runtime (`--runtime`,
default `small`), or from raw `--cpu`/`--memory` after
`flynn-host db-runtime:allow-custom` (`flynn addons:create postgres --cpu 300
--memory 384MB`; the runtime is then `custom` and an omitted value comes from
`small`). The provider checks them again with `dbruntime.ProcessResourcesFor`:
a custom size without allow-custom and memory below 128 MB are refused (400),
never started with the controller default. A follower without a
size of its own, the copy of an upgrade and the replacement after a failover get
the CPU and memory that the leader has at that time, also when
`flynn -a <instance> limit:set` changed them. `--runtime` with the name of another
runtime, `--cpu` and `--memory` give a follower its own size. A replica is kept off
its primary's host when another host has room for these limits and the volume.

A follower that is made again, because it broke or by an upgrade, keeps its CPU,
memory and volume when one of them differs from what its leader had until then.
Else it gets what its leader has now. The volume is never smaller than the
leader's. No release says who chose a size: after a `limit:set` on the leader
alone the follower differs, and keeps what it has. Run `limit:set` on the
follower too when both are to have the same.

The release also carries `FLYNN_DB_SHARED_BUFFERS` (25% of the memory limit)
and `FLYNN_DB_EFFECTIVE_CACHE_SIZE` (75%). `start.sh` writes them into
`postgresql.conf` on every start (`apply_memory_settings`), replacing initdb's
or the leader's copied value; check with `SHOW shared_buffers`. Instances
created before have no such env and keep `shared_buffers = 128MB` until
[maintenance](#resources-made-by-an-older-plugin) adds it.

## State machine

Unit tests drive an in-memory state machine. They do not start a Postgres
process. `NodePlan` records the one-node scale request a controller would
apply. Catch-up uses a fake lag that a test sets to zero.

Local dashboard development:

```text
docker compose up
```

Open `http://localhost:8091/dashboard/?app_id=demo`. Compose is not part of
plugin install.

## Cluster e2e

Live-cluster coverage for CLI and the dashboard lives in `cluster/`. The web
suite drives Chromium via Playwright. It is not run by `go test ./...`.

```text
cluster/run.sh --cluster local --web-only --headed
```

See `cluster/README.md`.

## Image build

`./script/plugin-build` stacks Flynn ubuntu-noble, a cached `img/packages.sh`
layer, and a binaries layer. Repeat builds skip apt while `img/` and the Flynn
OS layer stay the same. `GOCACHE` lives in `.plugin-build-cache/`. Set
`PLUGIN_BUILD_NO_PACKAGES_CACHE=1` to force a packages rebuild.


## Dashboard SSO

The SSO token must be signed with a key in the dashboard JWKS (matching `kid`), carry
`iss=flynn-dashboard`, `aud=flynn-plugin-ui` and an `exp`, and name this plugin
(`plugin=postgres`), so a token handed to another plugin cannot be replayed here
(`github.com/randy-girard/flynn/pkg/pluginui`). Every route that changes state, including replication, settings, the dump and restore, needs `app:resources:write`; a session with no permissions is refused. The dump (`/dashboard/api/dump`) is POST only; GET gets 405. Local tests may set
`DASHBOARD_SSO_OPTIONAL=1` and pass permissions in `X-Flynn-Dashboard-Permissions`.