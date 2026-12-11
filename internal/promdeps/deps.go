//go:build promdeps

// Package promdeps retains the TSDB packages until the block importer uses them.
package promdeps

import (
	_ "github.com/oklog/ulid/v2"
	_ "github.com/prometheus/prometheus/model/labels"
	_ "github.com/prometheus/prometheus/model/value"
	_ "github.com/prometheus/prometheus/storage"
	_ "github.com/prometheus/prometheus/tsdb/chunkenc"
	_ "github.com/prometheus/prometheus/tsdb/chunks"
	_ "github.com/prometheus/prometheus/tsdb/index"
	_ "github.com/prometheus/prometheus/tsdb/tombstones"
)
