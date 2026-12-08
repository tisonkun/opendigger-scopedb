package scopedb

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const DefaultEndpoint = "https://ap-southeast-1.aws.scopedb.cloud"

type Client struct {
	endpoint, apiKey string
	http             *http.Client
}

func NewClient(endpoint, apiKey string, httpClient *http.Client) *Client {
	if endpoint == "" {
		endpoint = DefaultEndpoint
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 2 * time.Minute}
	}
	// A redirect can replay a POST before the caller sees its response.
	client := *httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{strings.TrimRight(endpoint, "/"), apiKey, &client}
}

func schemaPath(database, schema string) string {
	return "/v1/catalog/databases/" + url.PathEscape(database) + "/schemas/" + url.PathEscape(schema)
}

func (c *Client) request(ctx context.Context, method, path string, body []byte, headers http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.endpoint+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for k, v := range headers {
		req.Header[k] = v
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	return c.http.Do(req)
}

func responseError(r *http.Response) error {
	b, _ := io.ReadAll(io.LimitReader(r.Body, 4096))
	return fmt.Errorf("ScopeDB HTTP %d: %s", r.StatusCode, strings.TrimSpace(string(b)))
}

func (c *Client) EnsureSchema(ctx context.Context, database, schema string, schemaJSON []byte) error {
	path := schemaPath(database, schema)
	r, err := c.request(ctx, "GET", path, nil, nil)
	if err != nil {
		return err
	}
	hdr := http.Header{"Content-Type": {"application/json"}}
	switch r.StatusCode {
	case 404:
		r.Body.Close()
	case 200:
		etag := r.Header.Get("ETag")
		r.Body.Close()
		if etag == "" {
			return errors.New("catalog response missing ETag")
		}
		hdr.Set("If-Match", etag)
		preview, err := c.request(ctx, "PUT", path+"?dry_run=true", schemaJSON, hdr)
		if err != nil {
			return err
		}
		defer preview.Body.Close()
		if preview.StatusCode/100 != 2 {
			return responseError(preview)
		}
		var change struct{ Destructive *bool }
		if err := json.NewDecoder(preview.Body).Decode(&change); err != nil {
			return err
		}
		if change.Destructive == nil {
			return errors.New("catalog preview missing destructive flag")
		}
		if *change.Destructive {
			return errors.New("refusing destructive catalog change")
		}
		if etag := preview.Header.Get("ETag"); etag != "" {
			hdr.Set("If-Match", etag)
		}
	default:
		defer r.Body.Close()
		return responseError(r)
	}
	applied, err := c.request(ctx, "PUT", path, schemaJSON, hdr)
	if err != nil {
		return err
	}
	defer applied.Body.Close()
	if applied.StatusCode/100 != 2 {
		return responseError(applied)
	}
	return nil
}

type QueryResult struct {
	Columns []string
	Rows    [][]*string
}

type snapshot struct {
	ID     string `json:"statement_id"`
	Status string
	Result struct {
		Metadata struct{ Fields []struct{ Name string } }
		Rows     [][]*string
	} `json:"result_set"`
	Error struct {
		Code    json.RawMessage
		Message string
	}
}

func wait(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

func (c *Client) Query(ctx context.Context, statement string, timeoutSec int) (*QueryResult, error) {
	body, err := json.Marshal(struct {
		Statement string `json:"statement"`
		Timeout   int    `json:"timeout_seconds"`
	}{statement, timeoutSec})
	if err != nil {
		return nil, err
	}
	method, path := "POST", "/v1/statements?format=json"
	hdr := http.Header{"Content-Type": {"application/json"}}
	for delay := 200 * time.Millisecond; ; delay = min(2*delay, 2*time.Second) {
		r, err := c.request(ctx, method, path, body, hdr)
		if err != nil {
			return nil, err
		}
		if r.StatusCode != 200 && r.StatusCode != 202 {
			defer r.Body.Close()
			return nil, responseError(r)
		}
		var s snapshot
		err = json.NewDecoder(r.Body).Decode(&s)
		r.Body.Close()
		if err != nil {
			return nil, err
		}
		switch s.Status {
		case "finished":
			result := &QueryResult{Rows: s.Result.Rows}
			for _, f := range s.Result.Metadata.Fields {
				result.Columns = append(result.Columns, f.Name)
			}
			return result, nil
		case "failed", "cancelled":
			return nil, fmt.Errorf("statement %s %s: %s %s", s.ID, s.Status, s.Error.Code, s.Error.Message)
		case "pending", "running":
			if s.ID == "" {
				return nil, errors.New("pending statement missing statement_id")
			}
			if err := wait(ctx, delay); err != nil {
				return nil, err
			}
			method, path, body, hdr = "GET", "/v1/statements/"+url.PathEscape(s.ID)+"?format=json", nil, nil
		default:
			return nil, fmt.Errorf("unknown statement status %q", s.Status)
		}
	}
}

func (c *Client) IngestNDJSON(ctx context.Context, database, schema, table string, ndjson []byte) (int64, error) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(ndjson); err != nil {
		return 0, err
	}
	if err := gz.Close(); err != nil {
		return 0, err
	}
	path := schemaPath(database, schema) + "/tables/" + url.PathEscape(table) + "/ingest"
	hdr := http.Header{"Content-Type": {"application/x-ndjson"}, "Content-Encoding": {"gzip"}}
	for attempt := 0; ; attempt++ {
		r, err := c.request(ctx, "POST", path, buf.Bytes(), hdr)
		if err != nil {
			return 0, err
		}
		if r.StatusCode == 429 && attempt < 4 {
			r.Body.Close()
			delay := 200 * time.Millisecond << attempt
			if sec, err := strconv.Atoi(r.Header.Get("Retry-After")); err == nil && sec >= 0 {
				delay = max(delay, time.Duration(sec)*time.Second)
			}
			if err := wait(ctx, delay); err != nil {
				return 0, err
			}
			continue
		}
		defer r.Body.Close()
		if r.StatusCode/100 != 2 {
			return 0, responseError(r)
		}
		var result struct {
			Status string
			Rows   *int64 `json:"num_rows_inserted"`
		}
		if err := json.NewDecoder(r.Body).Decode(&result); err != nil {
			return 0, err
		}
		if result.Status != "committed" || result.Rows == nil {
			return 0, fmt.Errorf("invalid ingest acknowledgement (status %q)", result.Status)
		}
		return *result.Rows, nil
	}
}
