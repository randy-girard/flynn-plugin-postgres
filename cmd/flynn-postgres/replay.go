package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// A server that starts can have a lot of WAL to replay: after a crash, and in a promote. It takes
// nobody before that. A job that ends meanwhile makes the next one replay the same WAL again, so
// it waits as long as postgres works.

var (
	replayRetryDelay = time.Second
	// replayIdle is how long the start of postgres may do nothing at all.
	replayIdle = 10 * time.Minute
	// replayNotes is how often the log says that it still waits.
	replayNotes = time.Minute
)

// whileStarting runs try until it gives no error. It ends when that has nothing to do with the
// start of postgres, when postgres has ended, or when work, which tells what the start has done,
// has been the same for replayIdle.
func whileStarting(try func() error, work func() (string, error)) error {
	var last string
	now := time.Now()
	deadline, note := now.Add(replayIdle), now.Add(replayNotes)
	for {
		err := try()
		if err == nil || !postgresStillStarting(err) {
			return err
		}
		done, gone := work()
		if gone != nil {
			return fmt.Errorf("%w: %w", gone, err)
		}
		now := time.Now()
		if done != last {
			last, deadline = done, now.Add(replayIdle)
		} else if now.After(deadline) {
			return fmt.Errorf("the start of postgres has done nothing for %s: %w", replayIdle, err)
		}
		if now.After(note) {
			fmt.Println("postgres still replays the WAL that it has, and then it takes clients")
			note = now.Add(replayNotes)
		}
		time.Sleep(replayRetryDelay)
	}
}

// startWork is what the processes that start the postgres in dir have done: one replays the WAL,
// and the checkpointer writes the result down. Its time on the CPU changes also while nothing else
// tells that it works.
func startWork(dir string) string {
	postmaster, _, _, _ := postmasterFile(dir)
	stats, _ := filepath.Glob("/proc/[0-9]*/stat")
	var done []string
	for _, path := range stats {
		stat, ok := processStat(path)
		if !ok || stat[1] != postmaster || postmaster == "" {
			continue
		}
		title, _ := os.ReadFile(filepath.Join(filepath.Dir(path), "cmdline"))
		if t := string(title); strings.Contains(t, "startup") || strings.Contains(t, "checkpointer") {
			done = append(done, strings.TrimRight(t, " \x00"), stat[11], stat[12])
		}
	}
	return strings.Join(done, " ")
}

// processStat are the fields of a /proc/<pid>/stat after the name: the state, the parent, and so
// on. The times on the CPU, in and outside of the process, are 11 and 12.
func processStat(path string) ([]string, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, false
	}
	stat := strings.Fields(string(raw[strings.LastIndexByte(string(raw), ')')+1:]))
	return stat, len(stat) > 12
}

// postmasterFile reads the file of a postgres that runs in dir.
func postmasterFile(dir string) (pid, port, socket, address string) {
	raw, _ := os.ReadFile(filepath.Join(dir, "postmaster.pid"))
	line := append(strings.Split(string(raw), "\n"), make([]string, 6)...)
	return line[0], line[3], line[4], line[5]
}

func processRuns(pid string) bool {
	id, err := strconv.Atoi(pid)
	if err != nil || id <= 0 {
		return false
	}
	stat, ok := processStat(filepath.Join("/proc", pid, "stat"))
	return ok && stat[0] != "Z"
}

// startToWrite starts the postgres of dataDir, a primary, for the statements of start.sh, and
// returns when it takes them. pg_ctl gives up after a minute of replay, and in a promote it does
// not wait for the end of that.
func startToWrite(bin string) error {
	i := &instance{role: "primary", controlData: func() (string, error) { return pgControlData(bin) },
		walRecords: func(timeline uint64, from string, n int) []walRecord { return pgWALRecords(bin, timeline, from, n) }}
	args := []string{"-D", dataDir, "-W"}
	// Without configFile: these statements must not wait for a follower (DATA-151). No app finds the
	// server at this time.
	if own := i.startArgs(); len(own) > 0 {
		args = append(args, "-o", strings.Join(own, " "))
	}
	cmd := asPostgres(filepath.Join(filepath.Dir(bin), "pg_ctl"), append(args, "start")...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("start postgres: %w", err)
	}
	seen, away, appears := false, 0, time.Now().Add(15*time.Second)
	if err := whileStarting(func() error {
		_, port, socket, address := postmasterFile(dataDir)
		if port == "" {
			return errors.New("the database system is starting up")
		}
		if socket == "" {
			socket = address
		}
		out, err := asPostgres(filepath.Join(filepath.Dir(bin), "psql"), "-X", "-h", socket, "-p", port, "-U", "postgres", "-d", "postgres", "-A", "-t", "-c", "SELECT pg_is_in_recovery()").CombinedOutput()
		if said := strings.TrimSpace(string(out)); err != nil {
			return fmt.Errorf("psql: %w: %s", err, said)
		} else if said != "f" {
			return errors.New("the database system is in recovery mode")
		}
		return nil
	}, func() (string, error) {
		pid, _, _, _ := postmasterFile(dataDir)
		if processRuns(pid) {
			seen, away = true, 0
		} else if away++; seen && away > 2 || time.Now().After(appears) {
			// Once can be the moment in which postgres takes over the file of a job that was killed.
			return "", endedInStart(dataDir, freeSpace, errors.New("see its lines before this one"))
		}
		return startWork(dataDir), nil
	}); err != nil {
		return err
	}
	promoted(dataDir)
	return nil
}

// endedInStart is the error for a postgres that ended before it took writes. A new timeline needs a
// new file of the WAL, 16 MB, and postgres says no more than that a write failed.
func endedInStart(dir string, free func(string) uint64, err error) error {
	err = fmt.Errorf("postgres ended during its start: %w", err)
	if has := free(dir); has > 0 && has < 20<<20 && exists(filepath.Join(dir, promotesFile)) {
		return fmt.Errorf("%w. A promote needs 20 MB on the volume, and %d MB are free: make the volume bigger (README of the plugin, \"A full volume\"), then the next start goes on", err, has>>20)
	}
	return err
}

// freeSpace is 0 when it is not known.
func freeSpace(dir string) uint64 {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0
	}
	return max(1, st.Bavail*uint64(st.Bsize))
}

func asPostgres(name string, args ...string) *exec.Cmd {
	return exec.Command("setpriv", append([]string{"--reuid=postgres", "--regid=postgres", "--init-groups", "--inh-caps=-all", name}, args...)...)
}
