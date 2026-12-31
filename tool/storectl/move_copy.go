package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/go-graphite/go-carbon/internal/v2daemon"
)

func copyMoveJournal(client *http.Client, endpoint, source, token string, status v2daemon.MoveStatus, out io.Writer) error {
	query := "?id=" + url.QueryEscape(status.ID)
	if source == "" && status.Journal.ManifestFiles != status.PartsTotal {
		return errors.New("unfinished copy requires --from")
	}
	for status.Journal.ManifestFiles < status.PartsTotal {
		start := status.Journal.ManifestFiles
		offset := strconv.Itoa(start)
		response, err := partGet(context.Background(), client, source, "/move-manifest/chunk?start="+offset, token)
		if err != nil {
			return err
		}
		err = moveHTTP(context.Background(), client, endpoint, http.MethodPost, "manifest"+query+"&start="+offset, response.Body, &status)
		if err = errors.Join(err, response.Body.Close()); err != nil {
			return err
		}
		if status.Journal == nil || status.Journal.ManifestFiles <= start {
			return errors.New("move manifest did not advance")
		}
	}
	for status.Journal.TransferFiles < status.PartsTotal {
		var batch v2daemon.MoveBatch
		if err := moveHTTP(context.Background(), client, endpoint, http.MethodGet, "batch"+query, nil, &batch); err != nil {
			return err
		}
		if len(batch.Files) == 0 {
			if batch.Start != status.PartsTotal {
				return errors.New("move receiver returned an incomplete transfer plan")
			}
			break
		}
		if source == "" {
			return errors.New("unfinished copy requires --from")
		}
		b, err := json.Marshal(batch.Files)
		if err != nil {
			return err
		}
		donorPath := "/move-parts"
		if batch.Stream {
			donorPath += "?stream=1"
		}
		response, err := partRequest(context.Background(), client, source, donorPath, token, http.MethodPost, bytes.NewReader(b))
		if err != nil {
			return err
		}
		action := "batch" + query + "&start=" + strconv.Itoa(batch.Start)
		if batch.Stream && response.Header.Get("Content-Type") == v2daemon.MoveStreamType {
			action += "&stream=1"
		}
		err = moveHTTP(context.Background(), client, endpoint, http.MethodPut, action, response.Body, &status)
		if err = errors.Join(err, response.Body.Close()); err != nil {
			return err
		}
		if status.Journal == nil || status.Journal.TransferFiles <= batch.Start {
			return errors.New("move transfer did not advance")
		}
	}
	if err := moveHTTP(context.Background(), client, endpoint, http.MethodPost, "adopt"+query, nil, &status); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(status)
}
