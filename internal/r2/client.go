package r2

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const DefaultBaseURL = "https://gharchive.open-digger.net"

var ErrNotFound = errors.New("archive not found")

type Manifest struct {
	HourUTC         string `json:"hour_utc"`
	EventCount      int64  `json:"event_count"`
	CompressedBytes int64  `json:"compressed_bytes"`
	SHA256          string `json:"-"`
}

func ParseHour(s string) (time.Time, error) {
	t, err := time.Parse("2006-01-02-15", s)
	if err == nil && FormatHour(t) == s {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("invalid archive hour %q", s)
}

func FormatHour(t time.Time) string {
	t = t.UTC()
	return fmt.Sprintf("%04d-%02d-%02d-%d", t.Year(), t.Month(), t.Day(), t.Hour())
}

func ExpandRange(from, to string) ([]string, error) {
	start, err := ParseHour(from)
	if err != nil {
		return nil, err
	}
	end, err := ParseHour(to)
	if err != nil {
		return nil, err
	}
	if start.After(end) {
		return nil, fmt.Errorf("from hour %s follows to hour %s", from, to)
	}
	var hours []string
	for t := start; !t.After(end); t = t.Add(time.Hour) {
		hours = append(hours, FormatHour(t))
	}
	return hours, nil
}

type Client struct {
	baseURL string
	http    *http.Client
}

func NewClient(baseURL string, httpClient *http.Client) *Client {
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Minute}
	}
	return &Client{strings.TrimRight(baseURL, "/"), httpClient}
}

func (c *Client) get(ctx context.Context, key string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL+"/"+key, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "opendigger-scopedb-sync/1.0")
	req.Header.Set("Accept-Encoding", "identity")
	return c.http.Do(req)
}

func (c *Client) FetchManifest(ctx context.Context, hour string) (*Manifest, error) {
	for attempt := 0; ; attempt++ {
		resp, err := c.get(ctx, hour+".manifest.json")
		if err == nil {
			switch {
			case resp.StatusCode == 200:
				var body []byte
				body, err = io.ReadAll(resp.Body)
				resp.Body.Close()
				if err == nil {
					var m Manifest
					if err = json.Unmarshal(body, &m); err != nil {
						return nil, err
					}
					m.SHA256 = fmt.Sprintf("%x", sha256.Sum256(body))
					return &m, nil
				}
			case resp.StatusCode == 404:
				resp.Body.Close()
				return nil, ErrNotFound
			default:
				resp.Body.Close()
				err = fmt.Errorf("manifest %s: HTTP %s", hour, resp.Status)
				if resp.StatusCode < 500 {
					return nil, err
				}
			}
		}
		if attempt == 3 {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond << attempt):
		}
	}
}

func (c *Client) StreamArchive(ctx context.Context, hour string, fn func([]byte) error) error {
	resp, err := c.get(ctx, hour+".json.gz")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 {
		return ErrNotFound
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("archive %s: HTTP %s", hour, resp.Status)
	}
	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		return err
	}
	defer gz.Close()
	r := bufio.NewReader(gz)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil && err != io.EOF {
			return err
		}
		if line = bytes.TrimRight(line, "\r\n"); len(line) > 0 {
			if err := fn(line); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
	}
}
