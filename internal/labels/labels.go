package labels

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tisonkun/opendigger-scopedb/internal/scopedb"
	"gopkg.in/yaml.v3"
)

const DefaultTarballURL = "https://codeload.github.com/X-lab2017/open-digger/tar.gz/refs/heads/master"

type LabelFields struct {
	ID        string `json:"id" yaml:"-"`
	Type      string `json:"type"`
	Name      string `json:"name"`
	NameZH    string `json:"name_zh" yaml:"name_zh"`
	UpdatedAt string `json:"updated_at" yaml:"-"`
}

type LabelRow struct {
	LabelFields   `yaml:",inline"`
	Description   string         `json:"description"`
	DescriptionZH string         `json:"description_zh" yaml:"description_zh"`
	Children      []string       `json:"children" yaml:"-"`
	Parents       []string       `json:"parents" yaml:"-"`
	Meta          map[string]any `json:"meta"`
}
type FlattenLabelRow struct {
	LabelFields
	Platform   string `json:"platform"`
	EntityID   int64  `json:"entity_id"`
	EntityType string `json:"entity_type"`
	EntityName string `json:"entity_name"`
}
type HierarchyRow struct {
	LabelFields
	ParentID     string `json:"parent_id"`
	ParentType   string `json:"parent_type"`
	ParentName   string `json:"parent_name"`
	ParentNameZH string `json:"parent_name_zh"`
	Level        int    `json:"level"`
}
type Dataset struct {
	Labels    []LabelRow
	Flattened []FlattenLabelRow
	Hierarchy []HierarchyRow
}

type Entity struct {
	ID        int64
	Name      string
	missingID bool
}

func (e *Entity) UnmarshalYAML(node *yaml.Node) error {
	var raw struct{ ID, Name string }
	if err := node.Decode(&raw); err != nil {
		return err
	}
	e.Name = raw.Name
	if raw.ID == "" {
		e.missingID = true
		return nil
	}
	id, err := strconv.ParseInt(raw.ID, 10, 64)
	if err != nil {
		return fmt.Errorf("entity %q: %w", raw.Name, err)
	}
	e.ID = id
	return nil
}

type Platform struct {
	Name, Type         string
	Orgs, Repos, Users []Entity
}

type entityKey struct {
	platform, platformType, kind string
	id                           int64
}
type member struct {
	entityKey
	name string
}

type item struct {
	LabelRow `yaml:",inline"`
	Data     struct {
		Labels    []string
		Platforms []Platform
	}
	members             []member
	resolving, resolved bool
}

func (it *item) resolve(items map[string]*item) error {
	if it.resolved {
		return nil
	}
	if it.resolving {
		return fmt.Errorf("cycle in label references at %s", it.ID)
	}
	it.resolving = true
	seen := make(map[entityKey]bool)
	add := func(m member) {
		if !seen[m.entityKey] {
			seen[m.entityKey] = true
			it.members = append(it.members, m)
		}
	}
	for _, p := range it.Data.Platforms {
		for _, group := range []struct {
			kind    string
			entries []Entity
		}{{"Repo", p.Repos}, {"Org", p.Orgs}, {"User", p.Users}} {
			for _, e := range group.entries {
				if !e.missingID {
					add(member{entityKey{p.Name, p.Type, group.kind, e.ID}, e.Name})
				}
			}
		}
	}
	for _, id := range it.Children {
		child := items[id]
		if err := child.resolve(items); err != nil {
			return err
		}
		for _, m := range child.members {
			add(m)
		}
	}
	it.resolving = false
	it.resolved = true
	return nil
}

func Parse(files map[string][]byte) (*Dataset, error) {
	items := make(map[string]*item)
	var ordered []*item
	updated := time.Now().UTC().Format(time.RFC3339)
	for _, file := range slices.Sorted(maps.Keys(files)) {
		if !strings.HasSuffix(file, ".yml") {
			continue
		}
		id := ":" + strings.TrimSuffix(file, ".yml")
		if path.Base(file) == "index.yml" {
			id = ":" + strings.TrimSuffix(strings.TrimSuffix(file, "index.yml"), "/")
		}
		if items[id] != nil {
			return nil, fmt.Errorf("%s: duplicate label %s", file, id)
		}
		it := &item{}
		if err := yaml.Unmarshal(files[file], it); err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		it.ID, it.UpdatedAt = id, updated
		it.Children, it.Parents = []string{}, []string{}
		items[id] = it
		ordered = append(ordered, it)
	}
	for _, it := range ordered {
		seen := make(map[string]bool)
		for _, ref := range it.Data.Labels {
			id := ref
			if !strings.HasPrefix(id, ":") {
				absolute := path.Join("/", strings.TrimPrefix(it.ID, ":"), ref)
				id = ":" + strings.TrimPrefix(absolute, "/")
			}
			child := items[id]
			if child == nil {
				return nil, fmt.Errorf("%s references unknown label %q", it.ID, id)
			}
			if !seen[id] {
				seen[id] = true
				it.Children = append(it.Children, id)
				child.Parents = append(child.Parents, it.ID)
			}
		}
	}
	ds := &Dataset{}
	for _, it := range ordered {
		if err := it.resolve(items); err != nil {
			return nil, err
		}
		ds.Labels = append(ds.Labels, it.LabelRow)
		for _, m := range it.members {
			ds.Flattened = append(ds.Flattened, FlattenLabelRow{it.LabelFields, m.platform, m.id, m.kind, m.name})
		}
		seen := map[string]bool{it.ID: true}
		frontier := []string{it.ID}
		for level := 1; len(frontier) > 0; level++ {
			var next []string
			for _, id := range frontier {
				for _, pid := range items[id].Parents {
					if seen[pid] {
						continue
					}
					seen[pid] = true
					p := items[pid]
					ds.Hierarchy = append(ds.Hierarchy, HierarchyRow{it.LabelFields, p.ID, p.Type, p.Name, p.NameZH, level})
					next = append(next, pid)
				}
			}
			frontier = next
		}
	}
	return ds, nil
}

func LoadFromDir(dir string) (*Dataset, error) {
	nested := filepath.Join(dir, "labeled_data")
	if info, err := os.Stat(nested); err == nil && info.IsDir() {
		dir = nested
	} else if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	root := os.DirFS(dir)
	files := make(map[string][]byte)
	err := fs.WalkDir(root, ".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type().IsRegular() && strings.HasSuffix(name, ".yml") {
			files[name], err = fs.ReadFile(root, name)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return Parse(files)
}

func LoadFromTarballURL(ctx context.Context, tarballURL string, httpClient *http.Client) (*Dataset, error) {
	if tarballURL == "" {
		tarballURL = DefaultTarballURL
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tarballURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "opendigger-scopedb-sync/1.0")
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("fetch label archive: HTTP %s", resp.Status)
	}
	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	archive := tar.NewReader(gz)
	files := make(map[string][]byte)
	for {
		h, err := archive.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		_, name, ok := strings.Cut("/"+h.Name, "/labeled_data/")
		if h.Typeflag != tar.TypeReg || !ok || !strings.HasSuffix(name, ".yml") {
			continue
		}
		files[name], err = io.ReadAll(archive)
		if err != nil {
			return nil, err
		}
	}
	return Parse(files)
}

type SyncResult struct{ Labels, Flattened, Hierarchy int64 }

func Sync(ctx context.Context, db *scopedb.Client, database, schema string, ds *Dataset) (*SyncResult, error) {
	var result SyncResult
	var err error
	result.Labels, err = replaceTable(ctx, db, database, schema, "labels", ds.Labels)
	if err != nil {
		return &result, err
	}
	result.Flattened, err = replaceTable(ctx, db, database, schema, "flatten_labels", ds.Flattened)
	if err != nil {
		return &result, err
	}
	result.Hierarchy, err = replaceTable(ctx, db, database, schema, "label_hierarchy", ds.Hierarchy)
	return &result, err
}

func replaceTable[T any](ctx context.Context, db *scopedb.Client, database, schema, table string, rows []T) (int64, error) {
	qualified := schema + "." + table
	if database != "scopedb" {
		qualified = database + "." + qualified
	}
	if _, err := db.Query(ctx, "DELETE FROM "+qualified, 300); err != nil {
		return 0, fmt.Errorf("delete %s: %w", qualified, err)
	}
	const maxBytes = 12 << 20
	const maxRows = 100_000
	var batch []byte
	var count int
	var committed int64
	flush := func() error {
		n, err := db.IngestNDJSON(ctx, database, schema, table, batch)
		if err != nil {
			return fmt.Errorf("ingest %s: %w", qualified, err)
		}
		committed += n
		batch = batch[:0]
		count = 0
		return nil
	}
	for _, row := range rows {
		data, err := json.Marshal(row)
		if err != nil {
			return committed, err
		}
		if len(data)+1 > maxBytes {
			return committed, fmt.Errorf("%s row exceeds %d bytes", table, maxBytes)
		}
		if count > 0 && (count == maxRows || len(batch)+len(data)+1 > maxBytes) {
			if err := flush(); err != nil {
				return committed, err
			}
		}
		batch = append(batch, data...)
		batch = append(batch, '\n')
		count++
	}
	if count > 0 {
		if err := flush(); err != nil {
			return committed, err
		}
	}
	return committed, nil
}
