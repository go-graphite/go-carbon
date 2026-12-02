package storeinspect

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
	"github.com/golang-jwt/jwt/v5"
)

const exportBudget = 32 << 20
const maxDecodedSlots = 2000000

type byteRecord struct {
	Type         string                 `json:"type"`
	Name         string                 `json:"name"`
	EncodedBytes int64                  `json:"encoded_bytes"`
	Oldest       []int64                `json:"oldest"`
	Newest       []int64                `json:"newest"`
	FinitePoints []int                  `json:"finite_points"`
	Retentions   []chunkstore.Retention `json:"retentions"`
	Error        string                 `json:"error,omitempty"`
}

func bytesMain(ctx context.Context, args []string, out io.Writer) error {
	f := flag.NewFlagSet("storectl inspect bytes", flag.ContinueOnError)
	host := f.String("host", "http://127.0.0.1:4242", "live buckyd read API")
	secret := f.String("secret-file", "", "read JWT secret file (never printed)")
	input := f.String("input", "", "name list or inspect names JSONL file; - for stdin")
	limit := f.Int("limit", 100, "maximum live names to export (1..10000, sorted input gives deterministic selection)")
	pause := f.Duration("pause", 100*time.Millisecond, "pause after each one-name read")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *input == "" || *secret == "" || *limit < 1 || *limit > 10000 || *pause < 0 {
		return errors.New("set -input and -secret-file; limit 1..10000; nonnegative pause; no positional arguments")
	}
	base, err := url.Parse(*host)
	if err != nil || base.Host == "" || (base.Scheme != "http" && base.Scheme != "https") || base.User != nil || base.RawQuery != "" || base.Fragment != "" || base.Path != "" {
		return errors.New("host must be an http(s) origin")
	}
	key, err := os.ReadFile(*secret)
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(key)) == 0 {
		return errors.New("empty JWT secret")
	}
	var src io.Reader = os.Stdin
	if *input != "-" {
		file, e := os.Open(*input)
		if e != nil {
			return e
		}
		defer file.Close()
		src = file
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DisableCompression = true
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 2 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("redirect refused") }}
	scan := bufio.NewScanner(src)
	scan.Buffer(make([]byte, 4096), 64<<10)
	enc := json.NewEncoder(out)
	done := 0
	failures := 0
	for scan.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := strings.TrimSpace(scan.Text())
		if name == "" {
			continue
		}
		if strings.HasPrefix(name, "{") {
			var row nameRecord
			if err := json.Unmarshal([]byte(name), &row); err != nil {
				return err
			}
			if row.Type != "name" || row.Kind != 1 {
				continue
			}
			name = row.Name
		}
		if name == "" || len(name) > 1024 {
			return errors.New("invalid name length")
		}
		token, e := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"exp": time.Now().Add(5 * time.Minute).Unix(), "namespaces": []string{"*"}, "ops": []string{"read"}}).SignedString(bytes.TrimSpace(key))
		if e != nil {
			return e
		}
		row := probeName(ctx, client, *host, token, name)
		if row.Error != "" {
			failures++
		}
		if err := enc.Encode(row); err != nil {
			return err
		}
		done++
		if done >= *limit {
			break
		}
		timer := time.NewTimer(*pause)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	if err := scan.Err(); err != nil {
		return err
	}
	if failures > 0 {
		return fmt.Errorf("%d of %d name exports failed; see JSON error records", failures, done)
	}
	return nil
}
func probeName(ctx context.Context, client *http.Client, host, token, name string) byteRecord {
	row := byteRecord{Type: "bytes", Name: name}
	body, _ := json.Marshal([]string{name})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, host+"/v1/transfer/export?store_format=100&max_bytes=33554432", bytes.NewReader(body))
	if err != nil {
		row.Error = err.Error()
		return row
	}
	req.Header.Set("X-Buckyd-Authorization", token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		row.Error = "export request failed"
		return row
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		row.Error = fmt.Sprintf("export HTTP %d", resp.StatusCode)
		return row
	}
	records, err := chunkstore.ReadTransferSize(io.LimitReader(resp.Body, exportBudget+1), exportBudget, resp.ContentLength)
	if err != nil {
		row.Error = err.Error()
		return row
	}
	if len(records) != 1 || records[0].Version.Name != name {
		row.Error = "export did not return the requested name"
		return row
	}
	return measureMetric(ctx, records[0])
}
func measureMetric(ctx context.Context, m chunkstore.TransferMetric) byteRecord {
	row := byteRecord{Type: "bytes", Name: m.Version.Name, Retentions: m.Config.Retentions}
	for _, kv := range m.Keys {
		row.EncodedBytes += int64(len(kv.Key) + len(kv.Value))
	}
	slots := 0
	for _, r := range m.Config.Retentions {
		if r.Count < 0 || r.Count > maxDecodedSlots-slots {
			row.Error = "decoded retention slots exceed 2000000 bound"
			return row
		}
		slots += r.Count
	}
	snapshot, err := chunkstore.TransferSnapshot(ctx, m, &whisperio.ContinuationCodec{}, time.Now)
	if err != nil {
		row.Error = err.Error()
		return row
	}
	for _, archive := range snapshot.Archives {
		var oldest, newest int64
		count := 0
		for _, p := range archive.Points {
			if math.IsNaN(p.Value) || math.IsInf(p.Value, 0) {
				continue
			}
			ts := int64(p.Timestamp)
			if count == 0 || ts < oldest {
				oldest = ts
			}
			if count == 0 || ts > newest {
				newest = ts
			}
			count++
		}
		row.Oldest = append(row.Oldest, oldest)
		row.Newest = append(row.Newest, newest)
		row.FinitePoints = append(row.FinitePoints, count)
	}
	return row
}
