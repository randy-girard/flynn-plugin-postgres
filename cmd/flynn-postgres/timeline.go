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
	if conf := filepath.Join(dataDir, configFile); exists(conf) { // start.sh makes it.
		args = append(args, "-c", "config_file="+conf)
	}
	return append(args, i.startArgs()...)
}

// startArgs are those of args that do not name files.
func (i *instance) startArgs() []string {
	var args []string
	if i.before.Named {
		// A standby connects with its cluster_name as the application_name. In the URL of the
		// primary the name would also be that of a copy that pg_basebackup makes.
		args = append(args, "-c", "cluster_name="+postgres.StandbyName(i.service))
	}
	if i.role == "follower" {
		// After the crash of one of its processes the postmaster would begin recovery again with these
		// arguments, and they have to be those for the WAL that is there then. So it ends, and the job
		// starts it again (ended). A primary goes on by itself.
		args = append(args, "-c", "restart_after_crash=off")
	}
	if exists(filepath.Join(dataDir, "recovery.signal")) {
		args = append(args, "-c", "restore_command=false", "-c", "hot_standby=off")
	} else if i.role != "follower" {
		return args
	}
	if out, err := i.controlData(); err == nil {
		if own := leftHistory(filepath.Join(dataDir, "pg_wal"), out, i.walRecords); own != "" {
			// Without this postgres does not start, or it takes the data of the primary for its own. So
			// a follower can be read: the plugin compares its data with those of the primary, and
			// replaces it when it may. When it has the only copy of something, the user can promote it.
			args = append(args, "-c", "recovery_target_timeline="+own)
			if i.role == "follower" {
				fmt.Println("this follower has changes from before the promote of its primary, which that never had: it keeps its own data and does not follow")
			}
		}
	}
	return args
}

var historyFile = regexp.MustCompile(`^([0-9A-F]{8})\.history$`)

// leftHistory is the recovery_target_timeline of a server with this output of pg_controldata that
// has data from after the point where the next timeline began, so it has to stay on its own. It is
// empty when the server can go on with the newest one in the directory pgWAL. The files there come
// from its primary. records are those of the WAL (walRecords).
func leftHistory(pgWAL, controlData string, records func(timeline uint64, from string, n int) []walRecord) string {
	at := map[string]string{}
	for _, line := range strings.Split(controlData, "\n") {
		key, val, _ := strings.Cut(line, ":")
		at[strings.TrimSpace(key)] = strings.TrimSpace(val)
	}
	checkpoint, okC := parseLSN(at["Latest checkpoint location"])
	timeline, err := strconv.ParseUint(at["Latest checkpoint's TimeLineID"], 10, 32)
	if !okC || err != nil {
		return ""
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
		return ""
	}
	history, err := os.ReadFile(filepath.Join(pgWAL, name))
	if err != nil {
		return ""
	}
	// Each line is a timeline before that one, and where the next one began.
	ends := map[uint64]string{}
	for _, line := range strings.Split(string(history), "\n") {
		if part := strings.Fields(line); len(part) >= 2 {
			id, err := strconv.ParseUint(part[0], 10, 32)
			if _, ok := parseLSN(part[1]); ok && err == nil {
				ends[id] = part[1]
			}
		}
	}
	// after tells whether the position pos of the timeline id is not on the way to the newest one.
	after := func(id uint64, pos int64) bool {
		end, ok := parseLSN(ends[id])
		return !ok || pos > end
	}
	// The end of recovery is 0/0 for a server that has not been a follower since its last clean stop.
	recovered, _ := parseLSN(at["Minimum recovery ending location"])
	recoveredOn, _ := strconv.ParseUint(at["Min recovery ending loc's timeline"], 10, 32)
	if recovered != 0 && recoveredOn != newest && after(recoveredOn, recovered) {
		return "current"
	}
	if after(timeline, checkpoint+1) { // The checkpoint is a record too.
		return "current"
	}
	// It writes these two only now and then. After a crash only the WAL tells what it had.
	for id := newest - 1; id >= timeline; id-- {
		if end, ok := ends[id]; ok && hasRecord(records, id, end) {
			if id > max(timeline, recoveredOn) {
				return strconv.FormatUint(id, 10)
			}
			return "current"
		}
	}
	return ""
}

// walRecord is where a record of the WAL begins, and the one before it.
type walRecord struct{ at, prev string }

// hasRecord tells whether the WAL of this timeline goes on at the position from. postgres uses old
// files again and does not empty them, so what is there can be of long ago. It is not when it is
// the next one after the record that it names as the one before.
func hasRecord(records func(uint64, string, int) []walRecord, timeline uint64, from string) bool {
	next := records(timeline, from, 1)
	if len(next) == 0 {
		return false
	}
	both := records(timeline, next[0].prev, 2)
	return len(both) == 2 && both[0].at == next[0].prev && both[1] == next[0]
}

var walRecordLine = regexp.MustCompile(`, lsn: ([0-9A-F]+/[0-9A-F]+), prev ([0-9A-F]+/[0-9A-F]+), desc: `)

// pgWALRecords are the first n whole records of a timeline at the position from or after it. A
// part of a record is none.
func pgWALRecords(postgresBin string, timeline uint64, from string, n int) (found []walRecord) {
	cmd := asPostgres(filepath.Join(filepath.Dir(postgresBin), "pg_waldump"), "-p", filepath.Join(dataDir, "pg_wal"),
		"-t", strconv.FormatUint(timeline, 10), "-s", from, "-n", strconv.Itoa(n))
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, _ := cmd.Output() // At the end of the WAL it is an error.
	for _, m := range walRecordLine.FindAllStringSubmatch(string(out), -1) {
		found = append(found, walRecord{at: m[1], prev: m[2]})
	}
	return found
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// promotesFile is there from the start of a promote until its server takes writes. postgres takes
// recovery.signal away before its last checkpoint, so start.sh cannot go by that alone: after a kill
// in between the server would stay on the old timeline.
const promotesFile = ".flynn-promotes"

// promoted says that the server in dir takes writes. When the file stays, the next start begins one
// more timeline, which loses nothing.
func promoted(dir string) {
	if err := os.Remove(filepath.Join(dir, promotesFile)); err != nil && !os.IsNotExist(err) {
		fmt.Println("the end of the promote is not noted:", err)
	}
}
