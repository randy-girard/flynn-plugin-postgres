package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/pluginjob"
	"github.com/randy-girard/flynn/pkg/pluginkit/pluginapi"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
)

// pluginAPIBase is the API a task calls: the controller's proxy in a plugin
// CLI job (FLYNN_PLUGIN_URL, NEW-88), POSTGRES_PLUGIN_URL, or the plugin.
func pluginAPIBase() string {
	def := "http://postgres-plugin.discoverd"
	if u := strings.TrimSpace(os.Getenv("POSTGRES_PLUGIN_URL")); u != "" {
		def = u
	}
	return pluginjob.APIBase(def)
}

// pluginLeaderBase is the API process that the start and the polls of an upgrade
// or a maintenance go to: only the one that started it knows the task.
func pluginLeaderBase() string {
	def := "http://leader.postgres-plugin.discoverd"
	if u := strings.TrimSpace(os.Getenv("POSTGRES_PLUGIN_URL")); u != "" {
		def = u
	}
	return pluginjob.LeaderAPIBase(def)
}

func runPluginTask(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: flynn-postgres-api task upgrade <resource> | create-db <resource> <database> | info <resource>")
	}
	switch args[0] {
	case "info":
		if len(args) < 2 {
			return fmt.Errorf("usage: flynn-postgres-api task info <resource>")
		}
		return runInfoTask(strings.TrimSpace(args[1]))
	case "maintenance":
		return pluginapi.Maintenance(args[1:], os.Stdout, nil, pluginLeaderBase(), waitForTask)
	case "upgrade":
		target := ""
		if len(args) > 1 {
			target = strings.TrimSpace(args[1])
		}
		if target == "" {
			return fmt.Errorf("upgrade requires a postgres resource name")
		}
		return runUpgradeTask(target)
	case "follow":
		return pluginapi.Follow(args[1:], os.Stdout, nil, pluginAPIBase()+"/databases", "FLYNN_POSTGRES")
	case "create-db":
		if len(args) < 3 {
			return fmt.Errorf("usage: flynn-postgres-api task create-db <resource> <database>")
		}
		return runCreateDBTask(strings.TrimSpace(args[1]), strings.TrimSpace(args[2]))
	case "wait":
		if len(args) < 2 {
			return fmt.Errorf("usage: flynn-postgres-api task wait <resource>")
		}
		return runWaitTask(strings.TrimSpace(args[1]))
	case "dump", "backups", "restore":
		return runBackupTask(args)
	case "export", "import":
		return runAppCopy(context.Background(), args[0], os.Getenv("DATABASE_URL"), os.Stdin, os.Stdout)
	case "sync":
		if len(args) < 2 || len(args) > 3 {
			return fmt.Errorf("usage: flynn-postgres-api task sync <resource> [on | off]")
		}
		return runSyncTask(strings.TrimSpace(args[1]), strings.TrimSpace(strings.Join(args[2:], "")))
	case "promote", "unfollow":
		if len(args) < 2 {
			return fmt.Errorf("usage: flynn-postgres-api task %s <resource> [--force]", args[0])
		}
		force := false
		for _, a := range args[2:] {
			switch strings.TrimSpace(a) {
			case "--force", "force":
				if args[0] != "promote" {
					return fmt.Errorf("unfollow does not take --force")
				}
				force = true
			case "":
			default:
				return fmt.Errorf("unknown %s argument %q", args[0], a)
			}
		}
		return runInstanceActionTask(args[0], strings.TrimSpace(args[1]), force)
	default:
		return fmt.Errorf("unknown task %q", args[0])
	}
}

// runBackupTask is pg:dump, :backups and :restore.
func runBackupTask(args []string) error {
	return tenantbackup.Task{Base: pluginAPIBase() + "/databases", Databases: true, Out: os.Stdout, Err: os.Stderr}.Run(args, nil)
}

func runCreateDBTask(resource, name string) error {
	if resource == "" {
		return fmt.Errorf("create-db requires a postgres resource name")
	}
	body, err := json.Marshal(map[string]string{"name": name})
	if err != nil {
		return err
	}
	resp, err := pluginapi.Do(nil, http.MethodPost, pluginAPIBase()+"/databases/"+resource+"/databases", "application/json", strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("create-db %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	fmt.Printf("created database %s on %s\n", name, resource)
	return nil
}

func runInfoTask(resource string) error {
	resource = strings.TrimSpace(resource)
	if resource == "" {
		return fmt.Errorf("info requires a postgres resource name")
	}
	resp, err := pluginapi.Do(nil, http.MethodGet, pluginAPIBase()+"/databases/"+resource, "", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("info %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	var info postgres.Info
	if err := json.Unmarshal(raw, &info); err != nil {
		return fmt.Errorf("info decode: %w", err)
	}
	followers := "-"
	if len(info.Followers) > 0 {
		followers = strings.Join(info.Followers, ", ")
	}
	leader := strings.TrimSpace(info.LeaderID)
	if leader == "" {
		leader = "-"
	}
	fmt.Printf("app\t%s\nrole\t%s\nleader\t%s\nfollows\t%s\nfollowers\t%s\nauto_failover\t%t\nreplica_pending\t%t\nlag_bytes\t%d\nengine\t%s\nimage\t%s\nhost\t%s\n",
		info.App, info.Role, leader, firstNonEmpty(info.Follows, "-"), followers, info.AutoFailover, info.ReplicaPending, info.LagBytes, info.EngineVersion, info.ImageStatus.Label(), info.Host)
	if info.CrashLoop != "" {
		fmt.Printf("crash_loop\t%s\n", info.CrashLoop)
	}
	if info.TLS != "" {
		fmt.Printf("tls\t%s\n", info.TLS)
	}
	if info.CutOff != "" {
		fmt.Printf("cut_off\t%s\n", info.CutOff)
	}
	if info.Synchronous != "" {
		fmt.Printf("synchronous\t%s\n", info.Synchronous)
	}
	for _, lost := range info.Failovers {
		fmt.Printf("failover\t%s\n", lost)
	}
	for _, old := range info.OldPrimaries {
		fmt.Printf("old_primary\t%s\n", old)
	}
	if len(info.Attachments) == 0 {
		fmt.Printf("attached\t-\n")
		return nil
	}
	for _, att := range info.Attachments {
		name := strings.Join(att.Keys, ",")
		if name == "" {
			name = strings.TrimSpace(att.As)
		}
		if name == "" {
			name = "-"
		}
		owner := ""
		if att.Owner {
			owner = "owner"
		}
		fmt.Printf("attached\t%s\t%s\t%s\n", att.App, name, owner)
	}
	return nil
}

func runWaitTask(resource string) error {
	resource = strings.TrimSpace(resource)
	if resource == "" {
		return fmt.Errorf("wait requires a postgres resource name")
	}
	deadline := time.Now().Add(postgres.DefaultUpgradeTimeout)
	var last string
	for time.Now().Before(deadline) {
		p, err := fetchProgress(resource)
		if err != nil {
			return err
		}
		line := postgres.FormatProgress(p)
		if line != last {
			fmt.Println(line)
			last = line
		}
		if p.Phase == postgres.PhaseFailed {
			msg := strings.TrimSpace(p.Error)
			if msg == "" {
				msg = "replica failed"
			}
			return fmt.Errorf("%s", msg)
		}
		if p.Ready {
			return nil
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("wait timed out")
}

func fetchProgress(resource string) (postgres.ReplicaProgress, error) {
	resp, err := pluginapi.Do(nil, http.MethodGet, pluginAPIBase()+"/databases/"+resource+"/progress", "", nil)
	if err != nil {
		return postgres.ReplicaProgress{}, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return postgres.ReplicaProgress{}, fmt.Errorf("progress %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	var p postgres.ReplicaProgress
	if err := json.Unmarshal(raw, &p); err != nil {
		return postgres.ReplicaProgress{}, fmt.Errorf("progress decode: %w", err)
	}
	return p, nil
}

func runInstanceActionTask(action, resource string, force bool) error {
	action = strings.TrimSpace(action)
	resource = strings.TrimSpace(resource)
	if resource == "" {
		return fmt.Errorf("%s requires a postgres resource name", action)
	}
	body := "{}"
	if force {
		body = `{"force":true}`
		fmt.Fprintf(os.Stderr, "WARNING: --force promotes %s without proving it has the primary's last writes. Writes it has not received are lost. If the host of the primary still runs, two primaries take writes.\n", resource)
	}
	resp, err := pluginapi.Do(nil, http.MethodPost, pluginAPIBase()+"/databases/"+resource+"/"+action, "application/json", strings.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("%s %s: %s", action, resp.Status, strings.TrimSpace(string(raw)))
	}
	fmt.Printf("%s %s\n", action, resource)
	if action == "promote" {
		printMovedApps(raw)
	}
	return nil
}

// runSyncTask is pg:sync. Without a state it only asks.
func runSyncTask(resource, state string) error {
	body, err := json.Marshal(map[string]string{"state": state})
	if err != nil {
		return err
	}
	resp, err := pluginapi.Do(nil, http.MethodPost, pluginAPIBase()+"/databases/"+resource+"/sync", "application/json", strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("sync %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	var said syncAnswer
	if err := json.Unmarshal(raw, &said); err != nil {
		return fmt.Errorf("sync decode: %w", err)
	}
	fmt.Printf("app\t%s\nsynchronous\t%s\n", said.App, said.Synchronous)
	return nil
}

// printMovedApps lists the apps a switchover moved and their keys (never
// the URLs: they carry the login).
func printMovedApps(raw []byte) {
	var res struct {
		Warning        string
		PreviousLeader *struct{ App string }
		Rewritten      []struct {
			App string
			Env map[string]string
		}
	}
	if json.Unmarshal(raw, &res) != nil {
		return
	}
	if res.PreviousLeader != nil && strings.TrimSpace(res.PreviousLeader.App) != "" {
		fmt.Printf("retired the previous primary %s (stopped)\n", res.PreviousLeader.App)
	}
	for _, a := range res.Rewritten {
		keys := make([]string, 0, len(a.Env))
		for k := range a.Env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		fmt.Printf("moved %s: %s\n", a.App, strings.Join(keys, ", "))
	}
	if res.Warning != "" {
		fmt.Fprintln(os.Stderr, "WARNING: "+res.Warning)
	}
}

func runUpgradeTask(target string) error {
	body, err := json.Marshal(map[string]string{"replication": string(postgres.ModeLogical)})
	if err != nil {
		return err
	}
	resp, err := pluginapi.Do(nil, http.MethodPost, pluginLeaderBase()+"/databases/"+target+"/upgrade", "application/json", strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != 200 {
		return fmt.Errorf("upgrade start %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	var task startedUpgrade
	if err := json.Unmarshal(raw, &task); err != nil {
		return fmt.Errorf("upgrade start: %w", err)
	}
	fmt.Printf("upgrade task %s for %s (%s)\n", task.ID, target, task.Status)
	if task.Notice != "" {
		fmt.Println(task.Notice)
	}
	return waitForTask(task.ID)
}

func waitForTask(id string) error {
	deadline := time.Now().Add(postgres.DefaultUpgradeTimeout)
	var last string
	for time.Now().Before(deadline) {
		resp, err := pluginapi.Do(nil, http.MethodGet, pluginLeaderBase()+"/tasks/"+id, "", nil)
		if err != nil {
			return err
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if resp.StatusCode != 200 {
			return fmt.Errorf("upgrade status %s: %s", resp.Status, strings.TrimSpace(string(raw)))
		}
		var task postgres.Task
		if err := json.Unmarshal(raw, &task); err != nil {
			return err
		}
		line := "status " + task.Status
		if task.Progress != nil {
			line = formatWaitLine(task.Status, *task.Progress)
		}
		if line != last {
			fmt.Println(line)
			last = line
		}
		switch task.Status {
		case postgres.TaskDone:
			fmt.Printf("upgrade complete (follower %s)\n", task.FollowerID)
			return nil
		case postgres.TaskFailed:
			return fmt.Errorf("upgrade failed: %s", task.Error)
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("upgrade timed out")
}
