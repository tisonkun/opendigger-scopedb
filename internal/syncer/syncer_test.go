package syncer_test

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tisonkun/opendigger-scopedb/internal/r2"
	"github.com/tisonkun/opendigger-scopedb/internal/scopedb"
	"github.com/tisonkun/opendigger-scopedb/internal/syncer"
)

const hour = "2026-12-07-0"
const manifest = `{"hour_utc":"2026-12-07-0","event_count":8,"compressed_bytes":123}` + "\n"

func TestHourParsingAndRange(t *testing.T) {
	for i := 0; i < 24; i++ {
		key := fmt.Sprintf("2026-12-07-%d", i)
		got, err := r2.ParseHour(key)
		if err != nil || got.Hour() != i || got.Location() != time.UTC || r2.FormatHour(got) != key {
			t.Fatalf("%s: %v, %v", key, got, err)
		}
	}
	for _, key := range []string{"2026-12-07-00", "2026-12-07-01", "2026-12-07-24", "2026-02-29-0", "2026-12-7-0", "2026-12-07--1", ""} {
		if _, err := r2.ParseHour(key); err == nil {
			t.Errorf("accepted %q", key)
		}
	}
	want := []string{"2026-12-31-22", "2026-12-31-23", "2027-01-01-0", "2027-01-01-1"}
	got, err := r2.ExpandRange(want[0], want[3])
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("range %v, %v", got, err)
	}
	if _, err := r2.ExpandRange(want[3], want[0]); err == nil {
		t.Fatal("accepted reversed range")
	}
}

func TestBuildEventRow(t *testing.T) {
	for _, id := range []string{`"9007199254740993"`, "9007199254740993"} {
		raw := fmt.Sprintf(`{"id":%s,"created_at":"2026-12-07T01:30:00.120+01:30","extra":{"text":"<&>"}}`, id)
		eventID, row, ok := syncer.BuildEventRow([]byte(raw), hour)
		if !ok || eventID != "9007199254740993" {
			t.Fatalf("id %q, ok %t", eventID, ok)
		}
		want := `{"event_time":"2026-12-07T00:00:00.12Z","event_id":"9007199254740993","archive_hour":"2026-12-07-0","payload":` + raw + "}"
		if string(row) != want {
			t.Fatalf("row %s, want %s", row, want)
		}
	}
	for _, raw := range []string{"{", `{"created_at":"2026-12-07T00:00:00Z"}`, `{"id":1}`, `{"id":1,"created_at":"yesterday"}`, event(`""`, 0), event("true", 0), event("null", 0)} {
		if _, _, ok := syncer.BuildEventRow([]byte(raw), hour); ok {
			t.Errorf("accepted %s", raw)
		}
	}
}

func event(id string, padding int) string {
	return fmt.Sprintf(`{"id":%s,"created_at":"2026-12-07T00:00:00Z","data":"%s"}`, id, strings.Repeat("x", padding))
}

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type fixture struct {
	t           *testing.T
	archive     []string
	prior       [][]string
	rejectBatch bool
	mu          sync.Mutex
	calls       []string
	checkpoints []syncer.Checkpoint
	batches     [][]string
	sizes       []int
}

func (f *fixture) syncer(cfg syncer.Config) *syncer.Syncer {
	client := &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
		if req.Body != nil {
			defer req.Body.Close()
		}
		w := httptest.NewRecorder()
		f.serve(w, req)
		resp := w.Result()
		resp.Request = req
		return resp, nil
	})}
	return syncer.New(r2.NewClient("https://r2.test", client), scopedb.NewClient("https://db.test", "key", client), cfg)
}

func (f *fixture) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Host == "r2.test" {
		if r.Header.Get("User-Agent") != "opendigger-scopedb-sync/1.0" {
			f.t.Error("missing archive user agent")
		}
		switch r.URL.Path {
		case "/" + hour + ".manifest.json":
			f.calls = append(f.calls, "manifest")
			io.WriteString(w, manifest)
		case "/" + hour + ".json.gz":
			f.calls = append(f.calls, "archive")
			gz := gzip.NewWriter(w)
			io.WriteString(gz, strings.Join(f.archive, "\r\n"))
			gz.Close()
		default:
			http.NotFound(w, r)
		}
		return
	}
	if r.Header.Get("Authorization") != "Bearer key" {
		f.t.Error("missing authorization")
	}
	const tables = "/v1/catalog/databases/scopedb/schemas/opendigger/tables/"
	switch r.URL.Path {
	case "/v1/statements":
		var body struct{ Statement string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			f.t.Error(err)
			return
		}
		switch body.Statement {
		case "FROM opendigger.ingest_checkpoints WHERE hour_utc = '" + hour + "' SELECT status, manifest_sha256 LIMIT 1":
			f.calls = append(f.calls, "lookup")
			rows, _ := json.Marshal(f.prior)
			fmt.Fprintf(w, `{"status":"finished","result_set":{"metadata":{"fields":[{"name":"status"},{"name":"manifest_sha256"}]},"rows":%s}}`, rows)
		case "DELETE FROM opendigger.github_events WHERE archive_hour = '" + hour + "'":
			f.calls = append(f.calls, "delete")
			io.WriteString(w, `{"status":"finished"}`)
		default:
			f.t.Errorf("unexpected statement %q", body.Statement)
		}
	case tables + "ingest_checkpoints/ingest", tables + "github_events/ingest":
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/x-ndjson" || r.Header.Get("Content-Encoding") != "gzip" {
			f.t.Errorf("invalid ingest request %s %v", r.Method, r.Header)
		}
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			f.t.Error(err)
			return
		}
		body, err := io.ReadAll(gz)
		gz.Close()
		if err != nil {
			f.t.Error(err)
			return
		}
		lines := bytes.Split(bytes.TrimSuffix(body, []byte{'\n'}), []byte{'\n'})
		if strings.Contains(r.URL.Path, "ingest_checkpoints") {
			var cp syncer.Checkpoint
			if err := json.Unmarshal(body, &cp); err != nil {
				f.t.Error(err)
				return
			}
			f.calls = append(f.calls, cp.Status)
			f.checkpoints = append(f.checkpoints, cp)
		} else {
			f.calls = append(f.calls, "batch")
			if f.rejectBatch {
				http.Error(w, "uncertain", 500)
				return
			}
			var ids []string
			for _, line := range lines {
				var row struct {
					ID string `json:"event_id"`
				}
				if err := json.Unmarshal(line, &row); err != nil {
					f.t.Error(err)
					return
				}
				ids = append(ids, row.ID)
			}
			f.batches = append(f.batches, ids)
			f.sizes = append(f.sizes, len(body))
		}
		fmt.Fprintf(w, `{"status":"committed","num_rows_inserted":%d}`, len(lines))
	default:
		f.t.Errorf("unexpected path %s", r.URL.Path)
		http.NotFound(w, r)
	}
}

func TestSyncHourDeduplicationAndBatching(t *testing.T) {
	f := fixture{t: t, archive: []string{event("1", 0), event(`"1"`, 0), "", "bad", event("2", 0), event("3", 0), event("4", 275), event("5", 275), event("6", 70000)}}
	cfg := syncer.Config{MaxBatchRows: 2, MaxBatchBytes: 500, Workers: 2}
	result, err := f.syncer(cfg).SyncHour(t.Context(), hour, false)
	if err != nil {
		t.Fatal(err)
	}
	if result.IngestedRows != 6 || result.DuplicateRows != 1 || result.SkippedInvalid != 1 || result.Batches != 5 {
		t.Fatalf("result %+v", result)
	}
	for i, b := range f.batches {
		if len(b) > 2 || (f.sizes[i] > 500 && !slices.Equal(b, []string{"6"})) {
			t.Fatalf("batch %v: %d bytes", b, f.sizes[i])
		}
	}
	slices.SortFunc(f.batches, func(a, b []string) int { return strings.Compare(a[0], b[0]) })
	if !reflect.DeepEqual(f.batches, [][]string{{"1", "2"}, {"3"}, {"4"}, {"5"}, {"6"}}) {
		t.Fatalf("batches %v", f.batches)
	}
	want := []string{"manifest", "lookup", "in_progress", "archive", "batch", "batch", "batch", "batch", "batch", "completed"}
	if !slices.Equal(f.calls, want) {
		t.Fatalf("calls %v", f.calls)
	}
	cp := f.checkpoints[1]
	if cp.HourUTC != hour || cp.ManifestSHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(manifest))) || cp.ManifestEvents != 8 || cp.IngestedRows != 6 {
		t.Fatalf("completed checkpoint %+v", cp)
	}
}

func TestSyncHourSkipsCompletedMatchingManifest(t *testing.T) {
	f := fixture{t: t, prior: [][]string{{"completed", fmt.Sprintf("%x", sha256.Sum256([]byte(manifest)))}}}
	got, err := f.syncer(syncer.Config{}).SyncHour(t.Context(), hour, false)
	if err != nil || !got.Skipped || !slices.Equal(f.calls, []string{"manifest", "lookup"}) {
		t.Fatalf("result %+v, error %v, calls %v", got, err, f.calls)
	}
}

func TestSyncHourRecoveryPersistsInProgressBeforeDelete(t *testing.T) {
	for _, force := range []bool{false, true} {
		f := fixture{t: t, archive: []string{event("1", 0)}}
		if !force {
			f.prior = [][]string{{"in_progress", "old"}}
		}
		_, err := f.syncer(syncer.Config{}).SyncHour(t.Context(), hour, force)
		want := []string{"manifest", "lookup", "in_progress", "delete", "archive", "batch", "completed"}
		if err != nil || !slices.Equal(f.calls, want) {
			t.Fatalf("force %t: %v, calls %v", force, err, f.calls)
		}
	}
}

func TestSyncHourUncertain5xxDoesNotRetryBatchAndMarksFailed(t *testing.T) {
	f := fixture{t: t, archive: []string{event("1", 0)}, rejectBatch: true}
	_, err := f.syncer(syncer.Config{}).SyncHour(t.Context(), hour, false)
	want := []string{"manifest", "lookup", "in_progress", "archive", "batch", "failed"}
	if err == nil || !slices.Equal(f.calls, want) {
		t.Fatalf("error %v, calls %v", err, f.calls)
	}
}

func TestSyncHourGroupsBatchesByUTCDay(t *testing.T) {
	f := fixture{t: t}
	for i, timestamp := range []string{"2026-12-07T00:00:00Z", "2026-12-06T00:30:00+01:00", "2026-12-06T12:00:00Z", "2026-12-05T23:00:00Z", "2026-12-07T00:30:00+01:00", "2026-12-06T23:30:00-01:00"} {
		f.archive = append(f.archive, fmt.Sprintf(`{"id":%d,"created_at":%q}`, i, timestamp))
	}
	got, err := f.syncer(syncer.Config{Workers: 1, MaxBatchBytes: 1 << 20}).SyncHour(t.Context(), hour, false)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{{"1", "3"}, {"2", "4"}, {"0", "5"}}
	if got.IngestedRows != 6 || got.Batches != 3 || !reflect.DeepEqual(f.batches, want) {
		t.Fatalf("result %+v, batches %v, want %v", got, f.batches, want)
	}
}
