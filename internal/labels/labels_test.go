package labels

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tisonkun/opendigger-scopedb/internal/scopedb"
)

func TestParseLabelsResolutionAndHierarchy(t *testing.T) {
	files := map[string][]byte{
		"foundations/lf/index.yml": []byte(`name: LF
type: Foundation
data:
  labels: [":companies/acme", ":companies/acme"]
`),
		"companies/acme/index.yml": []byte(`name: Acme
type: Company
data:
  labels: [widget]
`),
		"companies/acme/widget.yml": []byte(`name: Widget
name_zh: 部件
type: Project
data:
  platforms:
    - name: GitHub
      type: Code Hosting
      repos: [{id: "9007199254740993", name: acme/widget}, {id: 9007199254740993, name: duplicate}]
      orgs: [{id: 7, name: acme}]
`),
	}
	ds, err := Parse(files)
	if err != nil {
		t.Fatal(err)
	}
	const lf = ":foundations/lf"
	const acme = ":companies/acme"
	const widget = ":companies/acme/widget"
	children := map[string][]string{lf: {acme}, acme: {widget}, widget: {}}
	parents := map[string][]string{widget: {acme}, acme: {lf}, lf: {}}
	if len(ds.Labels) != 3 {
		t.Fatalf("labels %v", ds.Labels)
	}
	for _, l := range ds.Labels {
		if !reflect.DeepEqual(l.Children, children[l.ID]) || !reflect.DeepEqual(l.Parents, parents[l.ID]) {
			t.Errorf("%s children %v parents %v", l.ID, l.Children, l.Parents)
		}
		if _, err := time.Parse(time.RFC3339, l.UpdatedAt); err != nil {
			t.Error(err)
		}
	}
	var want []FlattenLabelRow
	for _, l := range ds.Labels {
		want = append(want, FlattenLabelRow{l.LabelFields, "GitHub", 9007199254740993, "Repo", "acme/widget"}, FlattenLabelRow{l.LabelFields, "GitHub", 7, "Org", "acme"})
	}
	if !reflect.DeepEqual(ds.Flattened, want) {
		t.Errorf("flattened %v, want %v", ds.Flattened, want)
	}
	levels := map[[2]string]int{{widget, acme}: 1, {acme, lf}: 1, {widget, lf}: 2}
	for _, row := range ds.Hierarchy {
		pair := [2]string{row.ID, row.ParentID}
		if level, ok := levels[pair]; !ok || level != row.Level {
			t.Errorf("unexpected ancestor %+v", row)
		}
		delete(levels, pair)
	}
	if len(levels) != 0 {
		t.Errorf("missing ancestors %v", levels)
	}
}

func TestParseLabelsRejectsCycle(t *testing.T) {
	_, err := Parse(map[string][]byte{"a.yml": []byte("data: {labels: [../b]}"), "b.yml": []byte("data: {labels: [../a]}")})
	if err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected cycle, got %v", err)
	}
}

func TestSyncReplacesAllThreeTables(t *testing.T) {
	fields := LabelFields{ID: ":a", Name: "A"}
	ds := Dataset{Labels: []LabelRow{{LabelFields: fields}}, Flattened: []FlattenLabelRow{{LabelFields: fields, EntityID: 7}, {LabelFields: fields, EntityID: 8}}, Hierarchy: []HierarchyRow{{LabelFields: fields, ParentID: ":p"}}}
	var calls []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/statements" {
			var q struct {
				Statement string
				Timeout   int `json:"timeout_seconds"`
			}
			if err := json.NewDecoder(r.Body).Decode(&q); err != nil || q.Timeout != 300 {
				t.Errorf("query %+v: %v", q, err)
			}
			calls = append(calls, q.Statement)
			io.WriteString(w, `{"status":"finished"}`)
			return
		}
		const prefix = "/v1/catalog/databases/scopedb/schemas/test/tables/"
		table := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, prefix), "/ingest")
		if r.URL.Path != prefix+table+"/ingest" || r.Header.Get("Content-Encoding") != "gzip" {
			t.Errorf("invalid ingest %s %v", r.URL.Path, r.Header)
		}
		calls = append(calls, table)
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		defer gz.Close()
		body, err := io.ReadAll(gz)
		if err != nil {
			t.Error(err)
			return
		}
		lines := bytes.Split(bytes.TrimSuffix(body, []byte{'\n'}), []byte{'\n'})
		for _, line := range lines {
			var row LabelFields
			if err := json.Unmarshal(line, &row); err != nil || row != fields {
				t.Errorf("row %s: %v", line, err)
			}
		}
		fmt.Fprintf(w, `{"status":"committed","num_rows_inserted":%d}`, len(lines))
	}))
	defer server.Close()
	got, err := Sync(t.Context(), scopedb.NewClient(server.URL, "key", server.Client()), "scopedb", "test", &ds)
	want := []string{"DELETE FROM test.labels", "labels", "DELETE FROM test.flatten_labels", "flatten_labels", "DELETE FROM test.label_hierarchy", "label_hierarchy"}
	if err != nil || *got != (SyncResult{1, 2, 1}) || !slices.Equal(calls, want) {
		t.Fatalf("result %+v, error %v, calls %v", got, err, calls)
	}
}
