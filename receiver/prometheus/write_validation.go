package prometheus

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
)

func isASCIILetter(c byte) bool {
	return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z'
}

func validateTenant(tenant string) error {
	if tenant == "" {
		return errors.New("no org id")
	}
	for i := range len(tenant) {
		c := tenant[i]
		if !isASCIILetter(c) && (c < '0' || c > '9') && !strings.ContainsRune("!-_.*'()", rune(c)) {
			return fmt.Errorf("tenant ID '%s' contains unsupported character '%c'", tenant, c)
		}
	}
	if len(tenant) > 150 {
		return errors.New("tenant ID is too long: max 150 characters")
	}
	if tenant == "." || tenant == ".." {
		return errors.New("tenant ID is '.' or '..'")
	}
	if tenant == "__mimir_cluster" {
		return errors.New("tenant ID is reserved")
	}
	return nil
}

func (rcv *Receiver) writeTenant(r *http.Request) (string, int, error) {
	values := r.Header.Values(rcv.header)
	if len(values) > 1 {
		return "", http.StatusUnauthorized, errors.New("multiple org IDs present")
	}
	scope := r.Header.Get(rcv.header)
	first, _, _ := strings.Cut(scope, "|")
	multiple := false
	for tenant := range strings.SplitSeq(scope, "|") {
		if err := validateTenant(tenant); err != nil {
			return "", http.StatusUnauthorized, err
		}
		multiple = multiple || tenant != first
	}
	if multiple {
		return "", http.StatusInternalServerError, errors.New("multiple org IDs present")
	}
	return first, 0, nil
}

const tenantLimitHelp = ". To adjust the related per-tenant limit, configure -%s, or contact your service administrator."

func validateWriteSeriesLabels(ls []prom.Label, bounds writeLabelBounds, scheme model.ValidationScheme, validNames []string) (string, error) {
	metric, metricIndex := "", -1
	for i, l := range ls {
		if l.Name == prom.NameLabel {
			metric, metricIndex = l.Value, i
			break
		}
	}
	if metric == "" {
		return "", errors.New("received series has no metric name (err-mimir-missing-metric-name)")
	}
	if !scheme.IsValidMetricName(metric) {
		sanitized := strings.Map(func(r rune) rune {
			if r > 127 {
				return -1
			}
			return r
		}, metric)
		if len(sanitized) != len(metric) {
			sanitized += " (non-ascii characters removed)"
		}
		return "", fmt.Errorf("received a series with invalid metric name: '%.200s' (err-mimir-metric-name-invalid)", sanitized)
	}
	series := func() string { return prom.WriteLabelString(ls) }
	kind, id := "a series", "max-label-names-per-series"
	maxLabels := bounds.names
	if strings.HasSuffix(metric, "_info") {
		maxLabels, kind, id = bounds.infoNames, "an info series", "max-label-names-per-info-series"
	}
	if len(ls) > maxLabels {
		text, ellipsis := series(), ""
		if utf8.RuneCountInString(text) > 200 {
			ellipsis = "…"
		}
		return "", fmt.Errorf("received %s whose number of labels exceeds the limit (actual: %d, limit: %d) series: '%.200s%s' (err-mimir-%s)"+tenantLimitHelp,
			kind, len(ls), maxLabels, text, ellipsis, id, "validation."+id)
	}
	for i, l := range ls {
		known := i < len(validNames) && l.Name != "" && validNames[i] == l.Name
		switch {
		case !known && !scheme.IsValidLabelName(l.Name):
			return "", fmt.Errorf("received a series with an invalid label: '%.200s' series: '%.200s' (err-mimir-label-invalid)", l.Name, series())
		case len(l.Name) > bounds.nameLength:
			return "", fmt.Errorf("received a series whose label name length exceeds the limit, label: '%.200s' series: '%.200s' (err-mimir-label-name-too-long)"+tenantLimitHelp,
				l.Name, series(), "validation.max-length-label-name")
		case i != metricIndex && !utf8.ValidString(l.Value):
			return "", fmt.Errorf("received a series with invalid value in label '%.200s': '%.200s' metric: '%.200s' (err-mimir-label-value-invalid)", l.Name, strings.ToValidUTF8(l.Value, "�"), metric)
		case len(l.Value) > bounds.valueLength:
			return "", fmt.Errorf("received a series whose label value length of %d exceeds the limit of %d, label: '%s', value: '%.200s' (truncated) series: '%.200s' (err-mimir-label-value-too-long)"+tenantLimitHelp,
				len(l.Value), bounds.valueLength, l.Name, l.Value, series(), "validation.max-length-label-value")
		case i > 0 && ls[i-1].Name == l.Name:
			return "", fmt.Errorf("received a series with duplicate label name, label: '%.200s' series: '%.200s' (err-mimir-duplicate-label-names)", l.Name, series())
		}
		if i < len(validNames) {
			validNames[i] = l.Name
		}
	}
	return metric, nil
}

type writeLabelBounds struct {
	names, infoNames, nameLength, valueLength int
}

func newWriteCollector(tenant string, now time.Time, maxLabels int, allowUTF8 bool, limits *prom.WriteLimits) writeSeriesCollector {
	c := writeSeriesCollector{
		tenant: tenant, now: now, allowUTF8: allowUTF8,
		labels: labels.NewScratchBuilder(0),
		bounds: writeLabelBounds{names: maxLabels, infoNames: 80, nameLength: 1024, valueLength: 2048},
	}
	// RW1 decoding borrows strings from the pooled request buffer.
	c.labels.SetUnsafeAdd(true)
	if limits == nil {
		return c
	}
	if limits.MaxLabelNames > 0 {
		c.bounds.names = limits.MaxLabelNames
	}
	if limits.MaxInfoLabelNames > 0 {
		c.bounds.infoNames = limits.MaxInfoLabelNames
	}
	if limits.MaxLabelNames > 0 || limits.MaxInfoLabelNames > 0 {
		c.bounds.infoNames = max(c.bounds.infoNames, c.bounds.names)
	}
	if limits.MaxLabelNameLength > 0 {
		c.bounds.nameLength = limits.MaxLabelNameLength
	}
	if limits.MaxLabelValueLength > 0 {
		c.bounds.valueLength = limits.MaxLabelValueLength
	}
	c.metadataLength = limits.MaxMetadataLength
	return c
}

type writeSeriesCollector struct {
	metrics        *prommetrics.Owner
	route          prommetrics.WriteRoute
	tenant         string
	now            time.Time
	allowUTF8      bool
	bounds         writeLabelBounds
	metadataLength *int
	rule           bool
	batch          []prom.WriteSeries
	name           []byte
	labels         labels.ScratchBuilder
	validNames     []string
	nameBlock      []byte
	pointBlock     []points.Point
	rejected       error
}

func (c *writeSeriesCollector) add(ls []prom.Label, data []points.Point) error {
	if len(data) == 0 {
		return nil
	}
	name, ls := c.seriesName(ls)
	if name == "" {
		c.metrics.Reject(c.route, prommetrics.InvalidLabels, len(data))
		return nil
	}
	for _, p := range data {
		if !c.validTimestamp(ls, p.Timestamp) {
			c.metrics.Reject(c.route, prommetrics.InvalidTime, len(data))
			return nil
		}
	}
	c.labels.Reset()
	for _, label := range ls {
		c.labels.Add(label.Name, label.Value)
	}
	c.batch = append(c.batch, prom.WriteSeries{Name: name, Data: c.copyPoints(data), HeadLabels: prom.NewWriteLabels(c.labels.Labels(), len(ls))})
	return nil
}

func (c *writeSeriesCollector) seriesName(ls []prom.Label) (string, []prom.Label) {
	// Remote Write normally sends sorted labels. Compact empty values while
	// checking their order, and keep the stable sort for unordered input.
	n, sorted := 0, true
	for i, l := range ls {
		if l.Value == "" {
			continue
		}
		sorted = sorted && (n == 0 || ls[n-1].Name <= l.Name)
		if n != i {
			ls[n] = l
		}
		n++
	}
	clear(ls[n:])
	ls = ls[:n]
	if !sorted {
		slices.SortStableFunc(ls, func(a, b prom.Label) int { return strings.Compare(a.Name, b.Name) })
	}
	scheme := model.LegacyValidation
	if c.allowUTF8 {
		scheme = model.UTF8Validation
	}
	metric, err := validateWriteSeriesLabels(ls, c.bounds, scheme, c.validNames)
	if err != nil {
		c.reject(err)
		return "", nil
	}
	appendName := prom.AppendValidatedLegacyName
	if c.allowUTF8 {
		appendName = prom.AppendValidatedName
	}
	dst := c.name[:0]
	if len(c.batch) >= 16 {
		if len(c.nameBlock) < 1024 {
			c.nameBlock = make([]byte, 16<<10)
		}
		dst = c.nameBlock[:0]
	}
	name := appendName(dst, c.tenant, metric, ls)
	if len(name) > v2part.MaxNameBytes {
		c.reject(errors.New("series identity exceeds native part limit"))
		return "", nil
	}
	if len(c.batch) >= 16 && len(name) <= cap(dst) {
		// Transfer an immutable prefix to the series. Only the unused tail
		// can be written by subsequent appends.
		c.nameBlock = c.nameBlock[len(name):]
		return unsafe.String(unsafe.SliceData(name), len(name)), ls
	}
	c.name = name
	return string(name), ls
}

func (c *writeSeriesCollector) copyPoints(data []points.Point) []points.Point {
	const blockPoints = 256
	if len(c.batch) < 16 || len(data) > blockPoints {
		return slices.Clone(data)
	}
	if len(c.pointBlock) < len(data) {
		c.pointBlock = make([]points.Point, blockPoints)
	}
	// The owner can compact the points in place or append a created
	// timestamp. Give it capacity for this series alone.
	out := c.pointBlock[:len(data):len(data)]
	c.pointBlock = c.pointBlock[len(data):]
	copy(out, data)
	return out
}

const dayMS = int64(24 * time.Hour / time.Millisecond)

func (c *writeSeriesCollector) validTimestamp(ls []prom.Label, ts int64) bool {
	if ts > c.now.Add(10*time.Minute).UnixMilli() {
		var metric string
		for _, l := range ls {
			if l.Name == prom.NameLabel {
				metric = l.Value
				break
			}
		}
		c.reject(fmt.Errorf("received a sample whose timestamp is too far in the future, timestamp: %d series: '%.200s' (err-mimir-too-far-in-future)"+tenantLimitHelp,
			ts, metric, "validation.create-grace-period"))
		return false
	}
	if ts < math.MinInt64+dayMS || ts >= math.MaxInt64-dayMS {
		c.reject(errors.New("sample timestamp outside native part bounds"))
		return false
	}
	return true
}

func (c *writeSeriesCollector) reject(err error) {
	if c.rejected == nil {
		c.rejected = err
	}
}
