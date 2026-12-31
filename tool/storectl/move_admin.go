package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2daemon"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"golang.org/x/sync/errgroup"
)

func copiedMoveParts(dir string) ([]v2core.MovePart, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	manifest, err := readPartSnapshot(filepath.Join(dir, "snapshot.json"))
	if err != nil {
		return nil, err
	}
	var parts []v2core.MovePart
	for _, file := range manifest.Parts {
		// SSTs can be much larger than the bounded descriptor JSON.
		if file.Bytes > v2part.MaxDescriptorBytes {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, file.ID+".part"))
		if err != nil {
			return nil, err
		}
		descriptor, err := v2part.ParseDescriptor(b)
		if err != nil {
			continue
		}
		parts = append(parts, v2core.MovePart{Path: filepath.Join(dir, fmt.Sprintf("%x.part", descriptor.SHA256)), Descriptor: descriptor})
	}
	if len(parts) == 0 {
		return nil, errors.New("no copied descriptors")
	}
	return parts, nil
}
func moveAdmin(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("move", flag.ContinueOnError)
	endpoint := fs.String("url", "", "daemon HTTP URL")
	action := fs.String("action", "status", "copy, prepare, adopt or status")
	id := fs.String("id", "", "prepared move ID")
	dir := fs.String("parts-dir", "", "received whole-file snapshot directory")
	source := fs.String("from", "", "retained whole-file snapshot HTTP URL")
	tokenPath := fs.String("part-token-file", "", "donor bearer token file")
	now := fs.Int64("now", 0, "adoption Unix clock (default daemon clock)")
	mount := fs.Bool("mount-empty", false, "mount verified name-keyed parts into empty coverage")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *endpoint == "" {
		return errors.New("move requires --url")
	}
	if *action == "copy" {
		token := ""
		if *tokenPath != "" {
			b, e := os.ReadFile(*tokenPath)
			if e != nil {
				return e
			}
			token = strings.TrimSpace(string(b))
			if len(token) < 32 {
				return errors.New("part token must contain at least 32 characters")
			}
		}
		return copyMoveWithToken(*endpoint, *source, *id, token, *now, *mount, out)
	}
	if *mount {
		return errors.New("--mount-empty requires copy")
	}
	method := http.MethodPost
	var body io.Reader
	switch *action {
	case "prepare":
		if *dir == "" {
			return errors.New("prepare requires --parts-dir")
		}
		parts, err := copiedMoveParts(*dir)
		if err != nil {
			return err
		}
		b, err := json.Marshal(v2daemon.MoveRequest{Parts: parts, Now: *now})
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	case "status":
		method = http.MethodGet
	case "adopt":
	default:
		return errors.New("unknown move action")
	}
	target := strings.TrimRight(*endpoint, "/") + "/admin/v2/move/" + *action + "?id=" + url.QueryEscape(*id)
	request, err := http.NewRequest(method, target, body)
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 2 * time.Minute}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("move %s: %s", *action, b)
	}
	_, err = io.Copy(out, response.Body)
	return err
}

func copyMoveWithToken(endpoint, source, id, token string, now int64, mount bool, out io.Writer) error {
	client := &http.Client{Timeout: 2 * time.Minute}
	ctx := context.Background()
	call := func(ctx context.Context, method, action string, body io.Reader) (status v2daemon.MoveStatus, err error) {
		err = moveHTTP(ctx, client, endpoint, method, action, body, &status)
		return status, err
	}
	var status v2daemon.MoveStatus
	var err error
	if id != "" {
		status, err = call(ctx, http.MethodGet, "status?id="+url.QueryEscape(id), nil)
	} else {
		if source == "" {
			return errors.New("copy requires --from")
		}
		var manifest v2daemon.MoveManifest
		err = readMoveSource(client, source, token, "/move-manifest", &manifest)
		var statusCode partHTTPStatus
		if errors.As(err, &statusCode) && statusCode == http.StatusNotFound {
			status, err = beginLegacyMove(ctx, client, source, token, now, mount, call)
		} else if err == nil {
			body, encodeErr := json.Marshal(v2daemon.MoveJournalRequest{MoveManifest: manifest, Now: now, Mount: mount})
			if encodeErr != nil {
				return encodeErr
			}
			status, err = call(ctx, http.MethodPost, "start", bytes.NewReader(body))
		}
	}
	if err != nil {
		return err
	}
	// Publish the move ID before sending either inventory pages or file bytes.
	if err = json.NewEncoder(out).Encode(status); err != nil {
		return err
	}
	if status.Done {
		return nil
	}
	if status.Journal != nil {
		return copyMoveJournal(client, endpoint, source, token, status, out)
	}
	send := func(ctx context.Context, p v2daemon.MoveFileStatus) error {
		if p.State == "verified" || p.State == "staged" || p.State == "active" {
			return nil
		}
		var body io.Reader
		if p.State != "received" {
			if source == "" {
				return errors.New("unfinished copy requires --from")
			}
			response, err := partGet(ctx, client, source, "/parts/"+p.Name, token)
			if err != nil {
				return err
			}
			defer response.Body.Close()
			body = response.Body
		}
		_, err := call(ctx, http.MethodPut, "part?id="+url.QueryEscape(status.ID)+"&part="+p.Name, body)
		return err
	}
	if status.CoverageMount {
		if err = copyCoverageFiles(ctx, status.Parts, send); err != nil {
			return err
		}
	} else {
		for _, p := range status.Parts {
			if err = send(ctx, p); err != nil {
				return err
			}
		}
	}
	status, err = call(ctx, http.MethodPost, "adopt?id="+url.QueryEscape(status.ID), nil)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(status)
}

func moveHTTP(ctx context.Context, client *http.Client, endpoint, method, action string, body io.Reader, dst any) error {
	r, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(endpoint, "/")+"/admin/v2/move/"+action, body)
	if err != nil {
		return err
	}
	response, err := client.Do(r)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("move %s: %s", action, b)
	}
	return json.NewDecoder(response.Body).Decode(dst)
}

func readMoveSource(client *http.Client, source, token, path string, dst any) error {
	response, err := partGet(context.Background(), client, source, path, token)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	return json.NewDecoder(io.LimitReader(response.Body, v2daemon.MoveManifestBytes)).Decode(dst)
}

func beginLegacyMove(ctx context.Context, client *http.Client, source, token string, now int64, mount bool, call func(context.Context, string, string, io.Reader) (v2daemon.MoveStatus, error)) (v2daemon.MoveStatus, error) {
	var snapshot v2core.PartSnapshot
	if err := readMoveSource(client, source, token, "/snapshot.json", &snapshot); err != nil {
		return v2daemon.MoveStatus{}, err
	}
	if err := snapshot.Validate(); err != nil {
		return v2daemon.MoveStatus{}, err
	}
	b, err := json.Marshal(v2daemon.MoveCopyRequest{Snapshot: snapshot, Now: now, Mount: mount})
	if err != nil {
		return v2daemon.MoveStatus{}, err
	}
	return call(ctx, http.MethodPost, "begin", bytes.NewReader(b))
}

// Keep later uploads moving while the receiver verifies a completed SST.
func copyCoverageFiles(ctx context.Context, files []v2daemon.MoveFileStatus, send func(context.Context, v2daemon.MoveFileStatus) error) error {
	// Most descriptors are small. Send those early and give the larger
	// remaining files more time to validate. Either arrival order is valid.
	const smallFile = 64 << 10
	slices.SortStableFunc(files, func(a, b v2daemon.MoveFileStatus) int {
		if a.Size <= smallFile || b.Size <= smallFile {
			return cmp.Compare(a.Size, b.Size)
		}
		return cmp.Compare(b.Size, a.Size)
	})
	group, uploadCtx := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for _, file := range files {
		if uploadCtx.Err() != nil {
			break
		}
		group.Go(func() error { return send(uploadCtx, file) })
	}
	return group.Wait()
}
