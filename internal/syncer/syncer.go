package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"github.com/tisonkun/opendigger-scopedb/internal/r2"
	"github.com/tisonkun/opendigger-scopedb/internal/scopedb"
)

type Config struct {
	Database      string
	Schema        string
	Workers       int
	MaxBatchBytes int
	MaxBatchRows  int
	Now           func() time.Time
}

type Checkpoint struct {
	HourUTC        string `json:"hour_utc"`
	Status         string `json:"status"`
	ManifestSHA256 string `json:"manifest_sha256"`
	ManifestEvents int64  `json:"manifest_events"`
	IngestedRows   int64  `json:"ingested_rows"`
}

type SyncResult struct {
	HourUTC        string
	Skipped        bool
	NotFound       bool
	IngestedRows   int64
	DuplicateRows  int64
	SkippedInvalid int64
	Batches        int
}

type Syncer struct {
	archives *r2.Client
	db       *scopedb.Client
	cfg      Config
}

func New(r2Client *r2.Client, dbClient *scopedb.Client, cfg Config) *Syncer {
	if cfg.Database == "" {
		cfg.Database = "scopedb"
	}
	if cfg.Schema == "" {
		cfg.Schema = "opendigger"
	}
	if cfg.Workers == 0 {
		cfg.Workers = 4
	}
	cfg.Workers = max(1, min(8, cfg.Workers))
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = 12 * 1024 * 1024
	}
	if cfg.MaxBatchRows <= 0 {
		cfg.MaxBatchRows = 100000
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Syncer{r2Client, dbClient, cfg}
}

func BuildEventRow(rawLine []byte, archiveHour string) (eventID string, rowJSON []byte, ok bool) {
	id, _, row, ok := buildEventRowWithDay(rawLine, archiveHour)
	return id, row, ok
}

func buildEventRowWithDay(rawLine []byte, archiveHour string) (eventID string, utcDay string, rowJSON []byte, ok bool) {
	var event struct {
		ID        json.RawMessage
		CreatedAt *time.Time `json:"created_at"`
	}
	if json.Unmarshal(rawLine, &event) != nil || len(event.ID) == 0 {
		return "", "", nil, false
	}
	switch b := event.ID[0]; {
	case b == '"':
		if json.Unmarshal(event.ID, &eventID) != nil || eventID == "" {
			return "", "", nil, false
		}
	case b == '-' || (b >= '0' && b <= '9'):
		eventID = string(event.ID)
	default:
		return "", "", nil, false
	}
	if event.CreatedAt == nil {
		return "", "", nil, false
	}
	row := struct {
		Time    string          `json:"event_time"`
		ID      string          `json:"event_id"`
		Hour    string          `json:"archive_hour"`
		Payload json.RawMessage `json:"payload"`
	}{event.CreatedAt.UTC().Format(time.RFC3339Nano), eventID, archiveHour, rawLine}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if enc.Encode(row) != nil {
		return "", "", nil, false
	}
	return eventID, event.CreatedAt.UTC().Format(time.DateOnly), bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}), true
}

func (s *Syncer) writeCheckpoint(ctx context.Context, cp Checkpoint) error {
	row := struct {
		Checkpoint
		UpdatedAt time.Time `json:"updated_at"`
	}{cp, time.Now().UTC()}
	data, err := json.Marshal(row)
	if err != nil {
		return err
	}
	n, err := s.db.IngestNDJSON(ctx, s.cfg.Database, s.cfg.Schema, "ingest_checkpoints", append(data, '\n'))
	if err != nil {
		return fmt.Errorf("write %s checkpoint: %w", cp.Status, err)
	}
	if n != 1 {
		return fmt.Errorf("write %s checkpoint: committed %d rows", cp.Status, n)
	}
	return nil
}

func (s *Syncer) SyncHour(ctx context.Context, hour string, force bool) (*SyncResult, error) {
	t, err := r2.ParseHour(hour)
	if err != nil {
		return nil, err
	}
	hour = r2.FormatHour(t)
	result := &SyncResult{HourUTC: hour}
	m, err := s.archives.FetchManifest(ctx, hour)
	if errors.Is(err, r2.ErrNotFound) {
		result.NotFound = true
		return result, nil
	}
	if err != nil {
		return nil, err
	}
	schema := s.cfg.Schema
	if s.cfg.Database != "scopedb" {
		schema = s.cfg.Database + "." + schema
	}
	found, err := s.db.Query(ctx, fmt.Sprintf("FROM %s.ingest_checkpoints WHERE hour_utc = '%s' SELECT status, manifest_sha256 LIMIT 1", schema, hour), 60)
	if err != nil {
		return nil, err
	}
	previous := len(found.Rows) > 0
	if previous {
		row := found.Rows[0]
		if len(row) != 2 || row[0] == nil || row[1] == nil {
			return nil, errors.New("invalid checkpoint row")
		}
		if !force && *row[0] == "completed" && *row[1] == m.SHA256 {
			result.Skipped = true
			return result, nil
		}
	}
	cp := Checkpoint{HourUTC: hour, Status: "in_progress", ManifestSHA256: m.SHA256, ManifestEvents: m.EventCount}
	if err := s.writeCheckpoint(ctx, cp); err != nil {
		return nil, err
	}
	if previous || force {
		_, err = s.db.Query(ctx, fmt.Sprintf("DELETE FROM %s.github_events WHERE archive_hour = '%s'", schema, hour), 300)
	}
	if err == nil {
		err = s.ingestHour(ctx, result)
	}
	cp.IngestedRows = result.IngestedRows
	if err != nil {
		recovery, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cp.Status = "failed"
		return nil, errors.Join(err, s.writeCheckpoint(recovery, cp))
	}
	cp.Status = "completed"
	if err := s.writeCheckpoint(ctx, cp); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Syncer) ingestHour(ctx context.Context, result *SyncResult) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	batches := make(chan []byte)
	var workers sync.WaitGroup
	var mu sync.Mutex
	for range s.cfg.Workers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for batch := range batches {
				if ctx.Err() != nil {
					return
				}
				count, err := s.db.IngestNDJSON(ctx, s.cfg.Database, s.cfg.Schema, "github_events", batch)
				if err != nil {
					cancel(err)
					return
				}
				mu.Lock()
				result.IngestedRows += count
				result.Batches++
				mu.Unlock()
			}
		}()
	}
	seen := make(map[string]struct{})
	type dayBatch struct {
		data []byte
		rows int
	}
	dayBatches := make(map[string]*dayBatch)
	flush := func(b *dayBatch) error {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case batches <- b.data:
			*b = dayBatch{}
			return nil
		}
	}
	err := s.archives.StreamArchive(ctx, result.HourUTC, func(line []byte) error {
		id, utcDay, row, ok := buildEventRowWithDay(line, result.HourUTC)
		if !ok {
			result.SkippedInvalid++
			return nil
		}
		if _, dup := seen[id]; dup {
			result.DuplicateRows++
			return nil
		}
		seen[id] = struct{}{}
		b := dayBatches[utcDay]
		if b == nil {
			b = &dayBatch{}
			dayBatches[utcDay] = b
		}
		if b.rows > 0 && len(b.data)+len(row)+1 > s.cfg.MaxBatchBytes {
			if err := flush(b); err != nil {
				return err
			}
		}
		b.data = append(b.data, row...)
		b.data = append(b.data, '\n')
		b.rows++
		if b.rows == s.cfg.MaxBatchRows || len(b.data) >= s.cfg.MaxBatchBytes {
			return flush(b)
		}
		return nil
	})
	if err == nil {
		var days []string
		for day, b := range dayBatches {
			if b.rows > 0 {
				days = append(days, day)
			}
		}
		slices.Sort(days)
		for _, day := range days {
			if err = flush(dayBatches[day]); err != nil {
				break
			}
		}
	}
	if err != nil {
		cancel(err)
	}
	close(batches)
	workers.Wait()
	return context.Cause(ctx)
}

func (s *Syncer) Catchup(ctx context.Context, lookbackHours, lagHours int, force bool) ([]*SyncResult, error) {
	if lookbackHours < 1 || lagHours < 0 {
		return nil, errors.New("lookback must be positive and lag non-negative")
	}
	end := s.cfg.Now().UTC().Truncate(time.Hour).Add(-time.Duration(lagHours) * time.Hour)
	start := end.Add(-time.Duration(lookbackHours-1) * time.Hour)
	return s.Backfill(ctx, r2.FormatHour(start), r2.FormatHour(end), force)
}

func (s *Syncer) Backfill(ctx context.Context, fromHour, toHour string, force bool) ([]*SyncResult, error) {
	hours, err := r2.ExpandRange(fromHour, toHour)
	if err != nil {
		return nil, err
	}
	var results []*SyncResult
	for _, hour := range hours {
		start := time.Now()
		result, err := s.SyncHour(ctx, hour, force)
		if err != nil {
			return results, fmt.Errorf("hour %s (%s): %w", hour, time.Since(start).Round(time.Millisecond), err)
		}
		status := "ingested"
		if result.Skipped {
			status = "skipped"
		} else if result.NotFound {
			status = "not_found"
		}
		log.Printf("hour=%s status=%s rows=%d duplicates=%d invalid=%d batches=%d elapsed=%s", hour, status, result.IngestedRows, result.DuplicateRows, result.SkippedInvalid, result.Batches, time.Since(start).Round(time.Millisecond))
		results = append(results, result)
	}
	return results, nil
}
