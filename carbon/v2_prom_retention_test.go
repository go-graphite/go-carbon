package carbon

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

// spec: Compact sample tiering leaves storage class unset unless explicitly opted in and rejects tiers that require a restore before reads.
func TestPerfCompactDataStorageClass(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "carbon.conf")
	common := fmt.Sprintf(`
[whisper]
enabled = false
[tcp]
enabled = false
[udp]
enabled = false
[pickle]
enabled = false
[grpc]
enabled = false
[carbonlink]
enabled = false
[carbonserver]
enabled = true
[v2]
enabled = true
mode = "v2-only"
path = %q
prom-block-upload = true
[v2.prometheus]
listen = "127.0.0.1:0"
`, filepath.Join(root, "owner"))
	const stores = `
[v2.prom-journal-s3]
bucket = "test"
region = "us-east-1"
endpoint = "http://127.0.0.1:1"
prefix = "test-stream"
path-style = true
[v2.prom-parts-s3]
bucket = "test"
region = "us-east-1"
endpoint = "http://127.0.0.1:1"
block-uploads-prefix = "test-blocks"
path-style = true
`
	const checkpoint = "intake-checkpoint-prefix = 'test-checkpoints'\n"
	const section = "\n[v2.prometheus.remote-retention]\nmode = "
	const archive = "archive-interval = '10m'\n"
	const compact = "compact-catalog-prefix = 'archive'\n"
	const readableTier = "GLACIER_IR"
	const storageClass = "compact-data-storage-class = '" + readableTier + "'\n"
	const enrollment = "require-managed-compact = true\n"
	const mirror = `[v2.prometheus.remote-retention.compact-mirror]
bucket = "replica"
region = "us-east-1"
endpoint = "http://127.0.0.1:1"
path-style = true
catalog-prefix = "mirror-archive"
`
	const stock = `[v2.prometheus.remote-retention.compact-stock]
bytes = 17179869184
keys = 1000
publication-bytes = 1073741824
publication-keys = 40
reclamation-bytes = 1073741824
reclamation-keys = 40
`
	managed := common + checkpoint + archive + stores + section + "'reclaim'\n" + compact
	for _, tc := range []struct {
		name, body, wantError string
		mode                  prompart.S3RetentionMode
	}{
		{"default", common + stores, "", prompart.S3RetentionOff},
		{"compact while off", common + checkpoint + archive + stores + section + "'off'\n" + compact, "", prompart.S3RetentionOff},
		{"compact directly readable tier", common + checkpoint + archive + stores + section + "'off'\n" + compact + storageClass, "", prompart.S3RetentionOff},
		{"compact rejects restore-required class", common + checkpoint + archive + stores + section + "'off'\n" + compact +
			"compact-data-storage-class = 'GLACIER'\n", "compact-data-storage-class", ""},
		{"compact class requires prefix", common + checkpoint + archive + stores + section + "'off'\n" + storageClass, "requires compact-catalog-prefix", ""},
		{"compact and per-seal observe", common + checkpoint + archive + stores + section + "'observe'\ncatalog-prefix = 'seals'\n" + compact, "", prompart.S3RetentionObserve},
		{"compact needs archive", common + checkpoint + stores + section + "'off'\n" + compact, "requires local archiving", ""},
		{"compact needs checkpoint", common + archive + stores + section + "'off'\n" + compact, "requires local archiving and S3 intake checkpoints", ""},
		{"compact needs its own prefix", common + checkpoint + archive + stores + section + "'observe'\ncatalog-prefix = 'archive'\n" + compact, "must differ from catalog-prefix", ""},
		{"compact rejects per-seal reclaim", managed + "catalog-prefix = 'seals'\n", "incompatible with per-seal", ""},
		{"compact rejects per-seal window", managed + "retention-window = '720h'\n", "incompatible with per-seal", ""},
		{"compact reclaim needs enrollment", managed + mirror + stock, "requires require-managed-compact", ""},
		{"compact reclaim needs mirror", managed + enrollment + stock, "requires require-managed-compact, compact-mirror", ""},
		{"compact reclaim needs stock", managed + enrollment + mirror, "requires require-managed-compact, compact-mirror and compact-stock", ""},
		{"compact reclaim rejects primary as mirror", managed + enrollment + strings.Replace(mirror, "replica", "test", 1) + stock, "independent catalog-only bucket", ""},
		{"compact reclaim rejects incompatible S3 service", managed + enrollment + strings.Replace(mirror, "127.0.0.1:1", "127.0.0.1:2", 1) + stock, "same S3 service", ""},
		{"compact reclaim rejects missing mirror prefix", managed + enrollment + strings.Replace(mirror, "catalog-prefix = \"mirror-archive\"\n", "", 1) + stock, "discovery prefix", ""},
		{"compact reclaim rejects unreserved stock", managed + enrollment + mirror + strings.Replace(stock, "reclamation-keys = 40", "reclamation-keys = 0", 1), "stock limits", ""},
		{"managed compact reclaim", managed + enrollment + mirror + stock, "", prompart.S3RetentionReclaim},
		{"managed compact cascade", managed + enrollment + "compact-cascade = true\n" + mirror + stock, "", prompart.S3RetentionReclaim},
		{"cascade requires managed compact", common + checkpoint + archive + stores + section + "'off'\n" + compact +
			"compact-cascade = true\n", "compact-cascade requires managed compact", ""},
		{"managed compact expiry", managed + enrollment + "compact-expiry-window = '720h'\n" + mirror + stock, "", prompart.S3RetentionReclaim},
		{"compact expiry rejects negative window", managed + enrollment + "compact-expiry-window = '-1h'\n" + mirror + stock, "compact-expiry-window must be non-negative", ""},
		{"compact expiry needs mirror and stock", managed + enrollment + "compact-expiry-window = '720h'\n", "requires require-managed-compact, compact-mirror and compact-stock", ""},
		{"compact expiry needs reclaim mode", common + checkpoint + archive + stores + section + "'observe'\n" + compact + enrollment + "compact-expiry-window = '720h'\n", "require compact-catalog-prefix in reclaim mode", ""},
		{"compact stock needs reclaim mode", common + checkpoint + archive + stores + section + "'off'\n" + compact + stock, "require compact-catalog-prefix in reclaim mode", ""},
		{"compact with writer cache", common + checkpoint + archive + "writer-seal-cache-bytes = 1\n" + stores + section + "'off'\n" + compact, "", prompart.S3RetentionOff},
		{"writer cache and archive without compact", common + checkpoint + archive + "writer-seal-cache-bytes = 1\n" + stores, "requires compact-catalog-prefix", ""},
		{"managed compact with writer cache", common + checkpoint + archive + "writer-seal-cache-bytes = 1\n" + stores + section + "'off'\n" + compact + "require-managed-compact = true\n", "", prompart.S3RetentionOff},
		{"off", common + stores + section + "'off'\n", "", prompart.S3RetentionOff},
		{"observe", common + checkpoint + stores + section + "'observe'\n", "", prompart.S3RetentionObserve},
		{"publish catalog", common + checkpoint + stores + section + "'observe'\ncatalog-prefix = 'compact'\n", "", prompart.S3RetentionObserve},
		{"catalog while off", common + checkpoint + stores + section + "'off'\ncatalog-prefix = 'compact'\n", "catalog-prefix requires remote retention observe mode", ""},
		{"invalid catalog prefix", common + checkpoint + stores + section + "'observe'\ncatalog-prefix = 'other/scope'\n", "catalog-prefix requires", ""},
		{"journal only", common + stores + section + "'observe'\n", "requires intake-checkpoint-prefix", ""},
		{"observe expiry", common + checkpoint + stores + section + "'observe'\ncatalog-prefix = 'compact'\nretention-window = '720h'\n", "", prompart.S3RetentionObserve},
		{"reclaim without catalog", common + checkpoint + stores + section + "'reclaim'\n", "reclaim requires a catalog-prefix", ""},
		{"reclaim expiry", common + checkpoint + stores + section + "'reclaim'\ncatalog-prefix = 'compact'\nretention-window = '720h'\n", "", prompart.S3RetentionReclaim},
		{"off with expiry", common + checkpoint + stores + section + "'off'\nretention-window = '720h'\n", "retention-window requires a managed catalog", ""},
		{"negative window", common + checkpoint + stores + section + "'observe'\ncatalog-prefix = 'compact'\nretention-window = '-1h'\n", "retention-window requires", ""},
		{"writer cache while off", common + checkpoint + "writer-seal-cache-bytes = 1\n" + stores + section + "'off'\n", "", prompart.S3RetentionOff},
		{"writer cache with observe", common + checkpoint + "writer-seal-cache-bytes = 1\n" + stores + section + "'observe'\n", "writer-seal-cache-bytes requires", ""},
		{"writer cache with reclaim", common + checkpoint + "writer-seal-cache-bytes = 1\n" + stores + section + "'reclaim'\ncatalog-prefix = 'compact'\nretention-window = '720h'\n", "writer-seal-cache-bytes requires", ""},
		{"mismatched buckets", common + checkpoint + strings.Replace(stores, `bucket = "test"`, `bucket = "other"`, 1) +
			section + "'observe'\n", "must share an S3 destination", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tc.body), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := ReadConfig(path)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("config error = %v, want %q", err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode := cfg.V2.Prometheus.RemoteRetention.mode(); mode != tc.mode {
				t.Fatalf("retention mode = %q, want %q", mode, tc.mode)
			}
			publication := cfg.V2.promPublicationConfig()
			switch tc.name {
			case "managed compact reclaim", "managed compact expiry", "managed compact cascade":
				if publication.CompactMirror.Bucket != "replica" || publication.CompactMirror.CatalogPrefix != "mirror-archive" ||
					publication.CompactStock.Keys != 1000 {
					t.Fatalf("compact mirror or stock settings were not mapped: %+v", publication)
				}
				wantHours := float64(0)
				if tc.name == "managed compact expiry" {
					wantHours = 720
				}
				if publication.CompactExpiryWindow.Hours() != wantHours {
					t.Fatalf("compact expiry window = %v, want %g hours", publication.CompactExpiryWindow, wantHours)
				}
			default:
				if publication.CompactMirror != nil || publication.CompactStock != nil || publication.CompactExpiryWindow != 0 {
					t.Fatalf("unexpected managed compact reclamation settings: %+v", publication)
				}
			}
			if publication.CompactCascade != (tc.name == "managed compact cascade") {
				t.Fatalf("compact cascade = %t", publication.CompactCascade)
			}
			wantClass := ""
			if strings.Contains(tc.body, storageClass) {
				wantClass = readableTier
			}
			if class := publication.CompactDataStorageClass; string(class) != wantClass {
				t.Fatalf("compact storage class = %q, want %q", class, wantClass)
			}
		})
	}
}
