package v2daemon

import (
	"encoding/xml"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

type testObjectKey struct {
	Key       string
	VersionID *string `xml:"VersionId,omitempty"`
	ETag      string  `xml:"ETag,omitempty"`
}

type testObjectDeleteError struct {
	Key, Code string
}

// deleteObjects handles the subset used by the unversioned journal emulation.
func (s *journalObjectTestServer) deleteObjects(w http.ResponseWriter, r *http.Request) {
	s.deleteCalls++
	var request struct {
		XMLName xml.Name        `xml:"Delete"`
		Objects []testObjectKey `xml:"Object"`
		Quiet   bool
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 2<<20))
	if err != nil || xml.Unmarshal(body, &request) != nil || len(request.Objects) == 0 || len(request.Objects) > 1000 {
		journalObjectError(w, http.StatusBadRequest, "MalformedXML")
		return
	}
	for _, object := range request.Objects {
		if object.Key == "" {
			journalObjectError(w, http.StatusBadRequest, "MalformedXML")
			return
		}
	}
	response := struct {
		XMLName xml.Name                `xml:"DeleteResult"`
		XMLNS   string                  `xml:"xmlns,attr"`
		Deleted []testObjectKey         `xml:"Deleted"`
		Errors  []testObjectDeleteError `xml:"Error"`
	}{XMLNS: "http://s3.amazonaws.com/doc/2006-03-01/"}
	for _, object := range request.Objects {
		s.deleteKeys = append(s.deleteKeys, object.Key)
		if s.deleteOmit[object.Key] {
			continue
		}
		code := s.deleteErrors[object.Key]
		if object.VersionID != nil {
			code = "InvalidArgument"
		}
		if replacement, ok := s.deleteReplace[object.Key]; ok {
			s.objects[object.Key] = replacement
			delete(s.deleteReplace, object.Key)
		}
		if current, exists := s.objects[object.Key]; exists && !s.ignoreDeleteETags && object.ETag != "" && current.etag != object.ETag {
			code = "PreconditionFailed"
		}
		if code != "" {
			response.Errors = append(response.Errors, testObjectDeleteError{Key: object.Key, Code: code})
			continue
		}
		delete(s.objects, object.Key)
		if !request.Quiet {
			response.Deleted = append(response.Deleted, testObjectKey{Key: object.Key})
		}
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).Encode(response)
}

func TestJournalObjectDeleteObjects(t *testing.T) {
	objects, cfg := journalStoreTest(t)
	const key = "a/<&>+%"
	objects.objects = map[string]journalObject{key: {}, key + "/child": {}, "held": {}, "versioned": {}}
	objects.deleteErrors = map[string]string{"held": "AccessDenied"}
	client, err := s3store.NewDefaultClient(t.Context(), cfg.JournalS3.Client)
	if err != nil {
		t.Fatal(err)
	}
	request := &s3.DeleteObjectsInput{
		Bucket: aws.String(cfg.JournalS3.Bucket),
		Delete: &types.Delete{Objects: []types.ObjectIdentifier{
			{Key: aws.String(key)}, {Key: aws.String("missing")}, {Key: aws.String("held")},
			{Key: aws.String("versioned"), VersionId: aws.String("unsupported")},
		}},
	}
	for _, quiet := range []bool{false, true} {
		request.Delete.Quiet = aws.Bool(quiet)
		out, err := client.DeleteObjects(t.Context(), request)
		if err != nil {
			t.Fatal(err)
		}
		var deleted []string
		for _, object := range out.Deleted {
			deleted = append(deleted, aws.ToString(object.Key))
		}
		if !quiet && !slices.Equal(deleted, []string{key, "missing"}) || quiet && len(deleted) != 0 {
			t.Fatalf("quiet=%t, deleted=%v", quiet, deleted)
		}
		if len(out.Errors) != 2 || aws.ToString(out.Errors[0].Key) != "held" ||
			aws.ToString(out.Errors[0].Code) != "AccessDenied" || aws.ToString(out.Errors[1].Code) != "InvalidArgument" {
			t.Fatalf("quiet=%t, unexpected per-key errors: %+v", quiet, out.Errors)
		}
	}
	want := map[string]journalObject{key + "/child": {}, "held": {}, "versioned": {}}
	if got := objects.snapshot(); !maps.EqualFunc(got, want, func(a, b journalObject) bool { return a.etag == b.etag }) {
		t.Fatalf("wrong surviving keys: %v", got)
	}
	for _, payload := range []string{
		"<Delete><Object><Key>held</Key></Object><Object><Key/></Object></Delete>",
		"<Delete>" + strings.Repeat("<Object><Key>versioned</Key></Object>", 1001) + "</Delete>",
		"<Delete>",
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
			cfg.JournalS3.Client.Endpoint+"/archive?delete", strings.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("invalid DeleteObjects returned %s", resp.Status)
		}
	}
	if got := objects.snapshot(); !maps.EqualFunc(got, want, func(a, b journalObject) bool { return a.etag == b.etag }) {
		t.Fatalf("invalid request changed objects: %v", got)
	}
}
