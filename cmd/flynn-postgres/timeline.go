package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
)

// args are those of postgres for the data directory as start.sh left it.
//
// A follower that is promoted begins a new timeline (DATA-112): recovery.signal is there until
// postgres has done that. Then a follower that had more than the promoted one cannot go on with
// it, and gets no mix of the data of both. restore_command is needed for that, and there is no
// archive. No client gets in before: a server in hot standby answers, and says that it is
// read-only.
func (i *instance) args() []string {
	args := []string{"-D", dataDir}
	if i.before.Named {
		// A standby connects with its cluster_name as the application_name. In the URL of the
		// primary the name would also be that of a copy that pg_basebackup makes.
		args = append(args, "-c", "cluster_name="+postgres.StandbyName(i.service))
	}
	if exists(filepath.Join(dataDir, "recovery.signal")) {
		args = append(args, "-c", "restore_command=false", "-c", "hot_standby=off")
	} else if i.role != "follower" {
		return args
	}
	if out, err := i.controlData(); err == nil && leftHistory(filepath.Join(dataDir, "pg_wal"), out) {
		// Without this postgres does not start. So a follower can be read: the plugin compares its
		// data with those of the primary, and replaces it when it may. When it has the only copy
		// of something, the user can promote it.
		args = append(args, "-c", "recovery_target_timeline=current")
		if i.role == "follower" {
			fmt.Println("this follower has changes from before the promote of its primary, which that never had: it keeps its own data and does not follow")
		}
	}
	return args
}

var historyFile = regexp.MustCompile(`^([0-9A-F]{8})\.history$`)

// leftHistory tells whether a server with this output of pg_controldata has data from after the
// point where the newest timeline in the directory pgWAL began. The files there come from its
// primary.
func leftHistory(pgWAL, controlData string) bool {
	at := map[string]string{}
	for _, line := range strings.Split(controlData, "\n") {
		key, val, _ := strings.Cut(line, ":")
		at[strings.TrimSpace(key)] = strings.TrimSpace(val)
	}
	checkpoint, okC := parseLSN(at["Latest checkpoint location"])
	timeline, err := strconv.ParseUint(at["Latest checkpoint's TimeLineID"], 10, 32)
	if !okC || err != nil {
		return false
	}
	files, _ := os.ReadDir(pgWAL)
	var newest uint64
	var name string
	for _, f := range files { // They are in the order of their names.
		if m := historyFile.FindStringSubmatch(f.Name()); m != nil {
			newest, _ = strconv.ParseUint(m[1], 16, 32)
			name = f.Name()
		}
	}
	if newest <= timeline {
		return false
	}
	history, err := os.ReadFile(filepath.Join(pgWAL, name))
	if err != nil {
		return false
	}
	// Each line is a timeline before that one, and where the next one began.
	ends := map[uint64]int64{}
	for _, line := range strings.Split(string(history), "\n") {
		if part := strings.Fields(line); len(part) >= 2 {
			id, err := strconv.ParseUint(part[0], 10, 32)
			if end, ok := parseLSN(part[1]); ok && err == nil {
				ends[id] = end
			}
		}
	}
	if end, ok := ends[timeline]; !ok || checkpoint >= end {
		return true
	}
	// 0/0 for a server that has not been a follower since its last clean stop.
	recovered, _ := parseLSN(at["Minimum recovery ending location"])
	timeline, _ = strconv.ParseUint(at["Min recovery ending loc's timeline"], 10, 32)
	if recovered == 0 || timeline == newest {
		return false
	}
	end, ok := ends[timeline]
	return !ok || recovered > end
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
