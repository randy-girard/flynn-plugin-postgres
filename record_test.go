package postgres

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	discoverd "github.com/randy-girard/flynn/discoverd/client"
	"github.com/randy-girard/flynn/pkg/httphelper"
)

// metaServer answers like discoverd: a write needs the index of the last one.
func metaServer(t *testing.T) (*discoverd.Client, map[string]*discoverd.ServiceMeta) {
	t.Helper()
	metas := map[string]*discoverd.ServiceMeta{}
	var index uint64 = 10
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := metas[r.URL.Path]
		if r.Method == http.MethodGet {
			if cur == nil {
				httphelper.ObjectNotFoundError(w, "service meta not found")
				return
			}
			httphelper.JSON(w, 200, cur)
			return
		}
		var next discoverd.ServiceMeta
		if err := json.NewDecoder(r.Body).Decode(&next); err != nil {
			t.Error(err)
		}
		switch {
		case cur == nil && next.Index != 0, cur != nil && next.Index != 0 && next.Index != cur.Index:
			httphelper.Error(w, httphelper.PreconditionFailedErr("wrong index"))
			return
		case cur != nil && next.Index == 0:
			httphelper.Error(w, httphelper.ObjectExistsErr("exists"))
			return
		}
		index++
		next.Index = index
		metas[r.URL.Path] = &next
		httphelper.JSON(w, 200, &next)
	}))
	t.Cleanup(srv.Close)
	return discoverd.NewClientWithURL(srv.URL), metas
}

func TestInstanceRecordsNeedTheLastIndex(t *testing.T) {
	c, _ := metaServer(t)
	r := NewInstanceRecords(c)
	rec, index, err := r.Get("pg")
	if err != nil || index != 0 || rec.Release != "" {
		t.Fatalf("%+v %d %v", rec, index, err)
	}
	if err := r.Put("pg", InstanceRecord{Release: "one"}, 0); err != nil {
		t.Fatal(err)
	}
	if err := r.Put("pg", InstanceRecord{Release: "two"}, 0); err == nil {
		t.Fatal("a write without the index replaced the record")
	}
	rec, index, err = r.Get("pg")
	if err != nil || rec.Release != "one" || index == 0 {
		t.Fatalf("%+v %d %v", rec, index, err)
	}
	if err := r.Put("pg", InstanceRecord{Release: "two"}, index); err != nil {
		t.Fatal(err)
	}
	if err := r.Put("pg", InstanceRecord{Release: "three"}, index); err == nil {
		t.Fatal("a write with an old index replaced the record")
	}
}

// staleRecords gives an old answer first, as a discoverd server does that has
// not applied the last write.
type staleRecords struct {
	InstanceRecords
	old   []InstanceRecord
	index uint64
}

func (s *staleRecords) Get(service string) (InstanceRecord, uint64, error) {
	if len(s.old) > 0 {
		rec := s.old[0]
		s.old = s.old[1:]
		return rec, s.index, nil
	}
	return s.InstanceRecords.Get(service)
}

func TestUpdateInstanceRecordDecidesOnTheLastRecord(t *testing.T) {
	old := recordRetry
	recordRetry = time.Millisecond
	defer func() { recordRetry = old }()
	c, _ := metaServer(t)
	r := NewInstanceRecords(c)
	if err := r.Put("pg", InstanceRecord{Release: "copy"}, 0); err != nil {
		t.Fatal(err)
	}
	_, index, _ := r.Get("pg")
	// The API gives the copy up. The copy has not seen that yet.
	if _, err := UpdateInstanceRecord(r, "pg", time.Second, func(rec *InstanceRecord) error { rec.Close("copy"); return nil }); err != nil {
		t.Fatal(err)
	}
	errClosed := errors.New("closed")
	stale := &staleRecords{InstanceRecords: r, old: []InstanceRecord{{Release: "copy"}}, index: index}
	_, err := UpdateInstanceRecord(stale, "pg", time.Second, func(rec *InstanceRecord) error {
		if rec.IsClosed("copy") {
			return errClosed
		}
		rec.Open = true
		return nil
	})
	if !errors.Is(err, errClosed) {
		t.Fatalf("err %v", err)
	}
	if rec, _, _ := r.Get("pg"); rec.Open {
		t.Fatal("a closed release opened")
	}
}

type noRecords struct{}

func (noRecords) Get(string) (InstanceRecord, uint64, error) {
	return InstanceRecord{}, 0, errors.New("discoverd is down")
}
func (noRecords) Put(string, InstanceRecord, uint64) error { return errors.New("discoverd is down") }

func TestUpdateInstanceRecordGivesUp(t *testing.T) {
	old := recordRetry
	recordRetry = time.Millisecond
	defer func() { recordRetry = old }()
	_, err := UpdateInstanceRecord(noRecords{}, "pg", 20*time.Millisecond, func(*InstanceRecord) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "discoverd is down") {
		t.Fatalf("err %v", err)
	}
}

func TestInstanceRecordKeepsTheLastClosedReleases(t *testing.T) {
	var rec InstanceRecord
	for i := range closedMax + 5 {
		rec.Close(strings.Repeat("r", i+1))
		rec.Close(strings.Repeat("r", i+1))
	}
	if len(rec.Closed) != closedMax || !rec.IsClosed(strings.Repeat("r", closedMax+5)) || rec.IsClosed("") {
		t.Fatalf("%v", rec.Closed)
	}
}

func TestTimelineSaved(t *testing.T) {
	for answer, want := range map[string]string{
		"1|00000001\n": "true", "1|00000002\n": "false", "2|00000002\n": "true", "16|0000000F\n": "true", "10|00000010\n": "false",
		"1|0": "true", "": "error", "1": "error", "x|1": "error", "|": "error",
	} {
		saved, err := TimelineSaved(answer)
		if got := fmt.Sprint(saved); err != nil && want != "error" || err == nil && got != want {
			t.Errorf("%q: %v, %v", answer, saved, err)
		}
	}
}
