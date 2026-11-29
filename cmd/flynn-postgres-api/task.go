package main

import (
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
		return runMaintenanceTask(args[1:])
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
		if len(args) < 3 {
			return fmt.Errorf("usage: flynn-postgres-api task follow <resource> <app> [--auto-failover]")
		}
		auto := false
		for _, a := range args[3:] {
			if a == "--auto-failover" || a == "auto-failover" {
				auto = true
			}
		}
		return runFollowTask(strings.TrimSpace(args[1]), strings.TrimSpace(args[2]), auto)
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

func rejectBackupFileFlags(args []string) error {
	for _, a := range args {
		if a == "-f" || a == "--file" || a == "-q" || a == "--quiet" || strings.HasPrefix(a, "--file=") || strings.HasPrefix(a, "-f=") {
			return fmt.Errorf("pg dump and restore do not take %s; dumps are stored in the blobstore", a)
		}
	}
	return nil
}

func runBackupTask(args []string) error {
	if len(args) < 2 || strings.TrimSpace(args[1]) == "" {
		return fmt.Errorf("usage: flynn-postgres-api task dump|backups|restore <resource> [timestamp]")
	}
	if err := rejectBackupFileFlags(args); err != nil {
		return err
	}
	resource := strings.TrimSpace(args[1])
	switch args[0] {
	case "dump":
		if len(args) != 2 {
			return fmt.Errorf("usage: flynn-postgres-api task dump <resource>")
		}
		var out struct {
			Timestamp string `json:"timestamp"`
			Error     string `json:"error"`
		}
		raw, code, err := pluginAPIJSON(http.MethodPost, pluginAPIBase()+"/databases/"+resource+"/backups", strings.NewReader(`{}`))
		if err != nil {
			return err
		}
		_ = json.Unmarshal(raw, &out)
		if code != http.StatusOK {
			if out.Error == "" {
				out.Error = strings.TrimSpace(string(raw))
			}
			return fmt.Errorf("dump: %s", out.Error)
		}
		fmt.Println(out.Timestamp)
		return nil
	case "backups":
		if len(args) != 2 {
			return fmt.Errorf("usage: flynn-postgres-api task backups <resource>")
		}
		raw, code, err := pluginAPIJSON(http.MethodGet, pluginAPIBase()+"/databases/"+resource+"/backups", nil)
		if err != nil {
			return err
		}
		if code != http.StatusOK {
			return fmt.Errorf("backups: %s", strings.TrimSpace(string(raw)))
		}
		var view struct {
			Backups []struct {
				Timestamp string   `json:"timestamp"`
				Databases []string `json:"databases"`
			} `json:"backups"`
		}
		if err := json.Unmarshal(raw, &view); err != nil {
			return err
		}
		for _, row := range view.Backups {
			fmt.Printf("%s %s\n", row.Timestamp, strings.Join(row.Databases, ","))
		}
		return nil
	case "restore":
		if len(args) > 3 {
			return fmt.Errorf("usage: flynn-postgres-api task restore <resource> [timestamp]")
		}
		body := "{}"
		if len(args) == 3 {
			raw, err := json.Marshal(map[string]string{"timestamp": args[2]})
			if err != nil {
				return err
			}
			body = string(raw)
		}
		raw, code, err := pluginAPIJSON(http.MethodPost, pluginAPIBase()+"/databases/"+resource+"/backups/restore", strings.NewReader(body))
		if err != nil {
			return err
		}
		if code != http.StatusOK {
			var out struct {
				Error string `json:"error"`
			}
			_ = json.Unmarshal(raw, &out)
			if out.Error == "" {
				out.Error = strings.TrimSpace(string(raw))
			}
			return fmt.Errorf("restore: %s", out.Error)
		}
		fmt.Println("restore complete")
		return nil
	default:
		return fmt.Errorf("unknown backup task %q", args[0])
	}
}

func pluginAPIJSON(method, rawURL string, body io.Reader) ([]byte, int, error) {
	contentType := ""
	if body != nil {
		contentType = "application/json"
	}
	resp, err := pluginAPIRequest(method, rawURL, contentType, body)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return raw, resp.StatusCode, err
}

func runFollowTask(leader, app string, autoFailover bool) error {
	if leader == "" || app == "" {
		return fmt.Errorf("follow requires a postgres resource and app name")
	}
	body, err := json.Marshal(map[string]any{"app": app, "auto_failover": autoFailover})
	if err != nil {
		return err
	}
	resp, err := pluginAPIRequest(http.MethodPost, pluginAPIBase()+"/databases/"+leader+"/follow", "application/json", strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("follow %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	var out struct {
		Env map[string]string `json:"env"`
	}
	_ = json.Unmarshal(raw, &out)
	name := ""
	if out.Env != nil {
		name = strings.TrimSpace(out.Env["FLYNN_POSTGRES"])
	}
	if name != "" {
		fmt.Printf("started streaming follower %s of %s for %s\n", name, leader, app)
		return nil
	}
	fmt.Printf("started streaming follower of %s for %s\n", leader, app)
	return nil
}

func runCreateDBTask(resource, name string) error {
	if resource == "" {
		return fmt.Errorf("create-db requires a postgres resource name")
	}
	body, err := json.Marshal(map[string]string{"name": name})
	if err != nil {
		return err
	}
	resp, err := pluginAPIRequest(http.MethodPost, pluginAPIBase()+"/databases/"+resource+"/databases", "application/json", strings.NewReader(string(body)))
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
	resp, err := pluginAPIRequest(http.MethodGet, pluginAPIBase()+"/databases/"+resource, "", nil)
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
	fmt.Printf("app\t%s\nrole\t%s\nleader\t%s\nfollows\t%s\nfollowers\t%s\nauto_failover\t%t\nreplica_pending\t%t\nlag_bytes\t%d\nengine\t%s\nhost\t%s\n",
		info.App, info.Role, leader, firstNonEmpty(info.Follows, "-"), followers, info.AutoFailover, info.ReplicaPending, info.LagBytes, info.EngineVersion, info.Host)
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
	resp, err := pluginAPIRequest(http.MethodGet, pluginAPIBase()+"/databases/"+resource+"/progress", "", nil)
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
		fmt.Fprintf(os.Stderr, "WARNING: --force promotes %s without proving it has the primary's last writes. Writes it has not received are lost.\n", resource)
	}
	resp, err := pluginAPIRequest(http.MethodPost, pluginAPIBase()+"/databases/"+resource+"/"+action, "application/json", strings.NewReader(body))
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

// printMovedApps lists the apps a switchover moved and their keys (never
// the URLs: they carry the login).
func printMovedApps(raw []byte) {
	var res struct {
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
}

func runMaintenanceTask(args []string) error {
	all := false
	var names []string
	for _, arg := range args {
		switch strings.TrimSpace(arg) {
		case "", "--all", "all":
			if strings.TrimSpace(arg) != "" {
				all = true
			}
		default:
			names = append(names, strings.TrimSpace(arg))
		}
	}
	body, err := json.Marshal(map[string]any{
		"all":       all,
		"instances": strings.Join(names, ","),
	})
	if err != nil {
		return err
	}
	resp, err := pluginAPIRequest(http.MethodPost, pluginAPIBase()+"/cluster/maintenance", "application/json", strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("maintenance %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	var out struct {
		Tasks   []postgres.Task `json:"tasks"`
		Skipped []string        `json:"skipped"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return fmt.Errorf("maintenance decode: %w", err)
	}
	if len(out.Tasks) == 0 && len(out.Skipped) == 0 {
		fmt.Println("no instances needed maintenance")
		return nil
	}
	for _, task := range out.Tasks {
		fmt.Printf("maintenance task %s for %s (%s)\n", task.ID, task.Target, task.Status)
	}
	for _, skip := range out.Skipped {
		fmt.Printf("skipped\t%s\n", skip)
	}
	if len(out.Tasks) == 1 && out.Tasks[0].ID != "" {
		return waitForTask(out.Tasks[0].ID)
	}
	return nil
}

func runUpgradeTask(target string) error {
	body, err := json.Marshal(map[string]string{"replication": string(postgres.ModeLogical)})
	if err != nil {
		return err
	}
	resp, err := pluginAPIRequest(http.MethodPost, pluginAPIBase()+"/databases/"+target+"/upgrade", "application/json", strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != 200 {
		return fmt.Errorf("upgrade start %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	var task postgres.Task
	if err := json.Unmarshal(raw, &task); err != nil {
		return fmt.Errorf("upgrade start: %w", err)
	}
	fmt.Printf("upgrade task %s for %s (%s)\n", task.ID, target, task.Status)
	return waitForTask(task.ID)
}

func waitForTask(id string) error {
	deadline := time.Now().Add(postgres.DefaultUpgradeTimeout)
	var last string
	for time.Now().Before(deadline) {
		resp, err := pluginAPIRequest(http.MethodGet, pluginAPIBase()+"/tasks/"+id, "", nil)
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
