package prometheus

import (
	"context"
	"encoding/binary"
	"hash/maphash"
	"math"
	"slices"
	"strings"
	"unicode/utf8"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/otlptranslator"
	"github.com/prometheus/prometheus/model/value"
	"google.golang.org/protobuf/encoding/protowire"
)

// decodeOTLPGauges translates protobuf gauges directly into the typed write
// buffer, including resource labels for the supported resource shapes. All other shapes go through
// pdata and the Prometheus converter. Nothing is submitted until the entire
// payload has passed these checks. Attribute values borrow body until collect
// converts the labels into owned series names.
func decodeOTLPGauges(ctx context.Context, body []byte, settings otlpSettings) (otlpAppender, bool) {
	if len(body) == 0 {
		return otlpAppender{}, false
	}
	d := otlpGaugeDecoder{
		settings:   settings,
		strings:    make(map[string]string),
		labelNames: make(map[string]*otlpGaugeLabel),
		series:     make(map[uint64]int),
		seed:       maphash.MakeSeed(),
		metricNamer: otlptranslator.MetricNamer{
			WithMetricSuffixes: settings.AddMetricSuffixes,
			UTF8Allowed:        settings.AllowUTF8,
		},
		labelNamer: otlptranslator.LabelNamer{
			UTF8Allowed:                 settings.AllowUTF8,
			UnderscoreLabelSanitization: settings.LabelNameUnderscoreSanitization,
			PreserveMultipleUnderscores: settings.LabelNamePreserveMultipleUnderscores,
		},
	}
	for len(body) != 0 {
		resource, tail, ok := otlpGaugeMessage(body, 1)
		if !ok || !d.resource(ctx, resource) {
			return otlpAppender{}, false
		}
		body = tail
	}
	return d.app, true
}

type otlpGaugeDecoder struct {
	settings       otlpSettings
	resourceLabels otlpGaugeResource
	app            otlpAppender
	strings        map[string]string
	labelNames     map[string]*otlpGaugeLabel
	metricNamer    otlptranslator.MetricNamer
	labelNamer     otlptranslator.LabelNamer
	labels         []prom.Label
	// Nearby points usually repeat their attribute names in wire order.
	labelOrder   [32]*otlpGaugeLabel
	orderChanged bool
	sortOrder    []int
	orderScratch [32]int
	sorted       [32]prom.Label

	series     map[uint64]int
	seed       maphash.Seed
	key        []byte
	labelBlock []prom.Label
	pointBlock []points.Point
}

type otlpGaugeResource struct {
	job, instance    string
	promoted, target []prom.Label
	first, last      int64
}

type otlpGaugeLabel struct {
	raw, name, lastValue string
}

type otlpGaugeSeries struct {
	labels []prom.Label
	data   []points.Point
}

// otlpGaugeMessage consumes a length-delimited field with a one-byte tag.
func otlpGaugeMessage(data []byte, field byte) (payload, tail []byte, ok bool) {
	if len(data) == 0 || data[0] != field<<3|2 {
		return nil, data, false
	}
	payload, n := protowire.ConsumeBytes(data[1:])
	if n < 0 {
		return nil, data, false
	}
	return payload, data[n+1:], true
}

func otlpGaugeAttribute(data []byte) (key, val []byte, ok bool) {
	// The Collector and other protobuf encoders can emit either field first.
	var any, rest []byte
	if len(data) != 0 && data[0] == 1<<3|2 {
		key, data, ok = otlpGaugeMessage(data, 1)
		if !ok {
			return nil, nil, false
		}
		any, data, ok = otlpGaugeMessage(data, 2)
	} else {
		any, data, ok = otlpGaugeMessage(data, 2)
		if !ok {
			return nil, nil, false
		}
		key, data, ok = otlpGaugeMessage(data, 1)
	}
	if !ok || len(data) != 0 || len(key) == 0 {
		return nil, nil, false
	}
	val, rest, ok = otlpGaugeMessage(any, 1)
	return key, val, ok && len(rest) == 0 && len(val) != 0
}

func (d *otlpGaugeDecoder) intern(b []byte) (string, bool) {
	if s, ok := d.strings[string(b)]; ok {
		return s, true
	}
	if !utf8.Valid(b) {
		return "", false
	}
	s := string(b)
	d.strings[s] = s
	return s, true
}

func (d *otlpGaugeDecoder) resource(ctx context.Context, data []byte) bool {
	var attrs []byte
	haveResource := false
	for fields := data; len(fields) != 0; {
		field := fields[0] >> 3
		payload, tail, ok := otlpGaugeMessage(fields, field)
		if !ok || field != 2 && (field != 1 || haveResource) {
			return false
		}
		if field == 1 {
			attrs, haveResource = payload, true
		}
		fields = tail
	}
	if !d.readResourceLabels(attrs) {
		return false
	}
	for len(data) != 0 {
		field := data[0] >> 3
		payload, tail, ok := otlpGaugeMessage(data, field)
		if !ok || field == 2 && !d.scope(ctx, payload) {
			return false
		}
		data = tail
	}
	return d.addTargetInfo()
}

func (d *otlpGaugeDecoder) readResourceLabels(attrs []byte) bool {
	r := &d.resourceLabels
	*r = otlpGaugeResource{promoted: r.promoted[:0], target: r.target[:0], first: math.MaxInt64}
	var namespace string
	haveExtra := false
	for len(attrs) != 0 {
		entry, rest, ok := otlpGaugeMessage(attrs, 1)
		if !ok {
			return false
		}
		key, val, ok := otlpGaugeAttribute(entry)
		if !ok {
			return false
		}
		var dst *string
		switch string(key) {
		case "service.name":
			dst = &r.job
		case "service.instance.id":
			dst = &r.instance
		case "service.namespace":
			dst = &namespace
		default:
			if len(d.settings.gaugeResourceLabels) == 0 {
				return false
			}
			haveExtra = true
		}
		if dst != nil {
			if *dst != "" {
				return false
			}
			*dst, ok = d.intern(val)
			if !ok {
				return false
			}
		}

		_, promote := d.settings.gaugeResourceLabels[string(key)]
		target := dst == nil || d.settings.KeepIdentifyingResourceAttributes && len(d.settings.gaugeResourceLabels) != 0
		if promote || target {
			label, ok := d.resourceLabel(key, val)
			if !ok {
				return false
			}
			if promote {
				r.promoted = append(r.promoted, label)
			}
			if target {
				r.target = append(r.target, label)
			}
		}
		attrs = rest
	}
	if r.job != "" && namespace != "" {
		r.job = namespace + "/" + r.job
	}
	if !haveExtra {
		r.target = r.target[:0]
	} else if r.instance == "" && r.job == "" {
		// The converter can also derive target identity from literal labels.
		return false
	}
	return true
}

func (d *otlpGaugeDecoder) resourceLabel(key, val []byte) (prom.Label, bool) {
	raw, ok := d.intern(key)
	if !ok {
		return prom.Label{}, false
	}
	name, err := d.labelNamer.Build(raw)
	if err != nil || name == prom.NameLabel {
		return prom.Label{}, false
	}
	value, ok := d.intern(val)
	return prom.Label{Name: name, Value: value}, ok
}

func (d *otlpGaugeDecoder) addTargetInfo() bool {
	r := &d.resourceLabels
	if len(r.target) == 0 || r.first == math.MaxInt64 {
		return true
	}
	// The converter inserts intermediate samples for longer spans. It also
	// deduplicates target_info across resources, so defer repeated targets.
	const targetIntervalMS = 150_000
	if r.last-r.first >= targetIntervalMS {
		return false
	}
	const metric = "target_info"
	d.setBaseLabels(metric)
	d.labels = append(d.labels, r.target...)
	d.sortOrder = nil
	seriesBefore := len(d.app.gauges)
	if !d.addPoint(points.Point{Timestamp: r.first, Value: 1}) || len(d.app.gauges) == seriesBefore {
		return false
	}
	if r.last != r.first && !d.addPoint(points.Point{Timestamp: r.last, Value: 1}) {
		return false
	}
	d.app.addMetadata(publicprom.MetricMetadata{
		Type:             publicprom.MetadataTypeNumber("gauge"),
		MetricFamilyName: metric,
		Help:             "Target metadata",
	})
	return true
}

func (d *otlpGaugeDecoder) scope(ctx context.Context, data []byte) bool {
	haveScope := false
	for len(data) != 0 {
		field := data[0] >> 3
		payload, tail, ok := otlpGaugeMessage(data, field)
		if !ok {
			return false
		}
		switch field {
		case 1:
			if haveScope || len(payload) != 0 {
				return false
			}
			haveScope = true
		case 2:
			if !d.metric(ctx, payload) {
				return false
			}
		default:
			return false
		}
		data = tail
	}
	return true
}

func (d *otlpGaugeDecoder) metric(ctx context.Context, data []byte) bool {
	var name, description, unit string
	var gauge []byte
	var seen uint8
	for len(data) != 0 {
		field := data[0] >> 3
		if field < 1 || field > 5 || seen&(1<<field) != 0 {
			return false
		}
		seen |= 1 << field
		fieldData, tail, ok := otlpGaugeMessage(data, field)
		if !ok {
			return false
		}
		var dst *string
		switch field {
		case 1:
			dst = &name
		case 2:
			dst = &description
		case 3:
			dst = &unit
		case 5:
			gauge = fieldData
		default:
			return false
		}
		if dst != nil {
			*dst, ok = d.intern(fieldData)
			if !ok {
				return false
			}
		}
		data = tail
	}
	if name == "" || len(gauge) == 0 {
		return false
	}
	name, err := d.metricNamer.Build(otlptranslator.Metric{
		Name: name,
		Unit: unit,
		Type: otlptranslator.MetricTypeGauge,
	})
	if err != nil || name == "target_info" && len(d.settings.gaugeResourceLabels) != 0 {
		return false
	}
	// Resource labels may change between metrics.
	d.sortOrder = nil
	for i := 0; len(gauge) != 0; i++ {
		if i%128 == 0 && ctx.Err() != nil {
			return false
		}
		dp, rest, ok := otlpGaugeMessage(gauge, 1)
		if !ok || !d.point(dp, name) {
			return false
		}
		gauge = rest
	}
	unitNamer := otlptranslator.UnitNamer{}
	d.app.addMetadata(publicprom.MetricMetadata{
		Type:             publicprom.MetadataTypeNumber("gauge"),
		MetricFamilyName: name,
		Help:             description,
		Unit:             unitNamer.Build(unit),
	})
	return true
}

func (d *otlpGaugeDecoder) setBaseLabels(name string) {
	r := &d.resourceLabels
	d.labels = append(d.labels[:0], prom.Label{Name: prom.NameLabel, Value: name})
	if r.instance != "" {
		d.labels = append(d.labels, prom.Label{Name: "instance", Value: r.instance})
	}
	if r.job != "" {
		d.labels = append(d.labels, prom.Label{Name: "job", Value: r.job})
	}
}

func (d *otlpGaugeDecoder) point(data []byte, name string) bool {
	d.orderChanged = false
	d.setBaseLabels(name)
	d.labels = append(d.labels, d.resourceLabels.promoted...)
	var ts int64
	var sample float64
	var haveStart, haveTime, haveValue, haveFlags, stale bool
	for len(data) != 0 {
		switch data[0] {
		case 2<<3 | 1:
			// Some producers populate this optional field even on gauges.
			if d.settings.createdTimestampZero || haveStart || len(data) < 9 {
				return false
			}
			haveStart = true
			data = data[9:]
		case 3<<3 | 1:
			if haveTime || len(data) < 9 {
				return false
			}
			haveTime = true
			ns := int64(binary.LittleEndian.Uint64(data[1:9]))
			if ns < 0 && len(d.resourceLabels.target) != 0 {
				return false
			}
			ts = ns / 1_000_000
			data = data[9:]
		case 4<<3 | 1, 6<<3 | 1:
			if haveValue || len(data) < 9 {
				return false
			}
			haveValue = true
			bits := binary.LittleEndian.Uint64(data[1:9])
			if data[0] == 4<<3|1 {
				sample = math.Float64frombits(bits)
			} else {
				sample = float64(int64(bits))
			}
			data = data[9:]
		case 7<<3 | 2:
			entry, tail, ok := otlpGaugeMessage(data, 7)
			if !ok || !d.attribute(entry) {
				return false
			}
			data = tail
		case 8 << 3:
			flags, n := protowire.ConsumeVarint(data[1:])
			if haveFlags || n < 0 || flags > math.MaxUint32 {
				return false
			}
			haveFlags, stale = true, flags&1 != 0
			data = data[n+1:]
		default:
			return false
		}
	}
	// The protobuf defaults for an absent timestamp or numeric value are zero.
	if stale {
		sample = math.Float64frombits(value.StaleNaN)
	}
	if r := &d.resourceLabels; len(r.target) != 0 {
		r.first, r.last = min(r.first, ts), max(r.last, ts)
	}
	return d.addPoint(points.Point{Timestamp: ts, Value: sample})
}

func (d *otlpGaugeDecoder) sortedLabels() []prom.Label {
	n := len(d.labels)
	if n > len(d.sorted) {
		d.sortOrder = nil
		slices.SortFunc(d.labels, func(a, b prom.Label) int { return strings.Compare(a.Name, b.Name) })
		return d.labels
	}
	if d.orderChanged || len(d.sortOrder) != n {
		d.sortOrder = d.orderScratch[:n]
		for i := range n {
			d.sortOrder[i] = i
		}
		slices.SortFunc(d.sortOrder, func(a, b int) int { return strings.Compare(d.labels[a].Name, d.labels[b].Name) })
	}
	for i, pos := range d.sortOrder {
		d.sorted[i] = d.labels[pos]
	}
	return d.sorted[:n]
}

func (d *otlpGaugeDecoder) addPoint(point points.Point) bool {
	labels := d.sortedLabels()
	key := d.key[:0]
	for i, l := range labels {
		if i > 0 && labels[i-1].Name == l.Name {
			return false // The general converter handles collisions.
		}
		// 0xff cannot occur in the validated UTF-8 strings.
		key = append(key, l.Name...)
		key = append(key, 0xff)
		key = append(key, l.Value...)
		key = append(key, 0xff)
	}
	d.key = key
	// Keep the full label set only once. Probe past hash collisions and
	// compare all labels before adding a point to an existing series.
	for hash := maphash.Bytes(d.seed, key); ; hash++ {
		idx, found := d.series[hash]
		if !found {
			d.series[hash] = len(d.app.gauges)
			if len(d.labelBlock) < len(labels) {
				d.labelBlock = make([]prom.Label, max(256, len(labels)))
			}
			n := copy(d.labelBlock, labels)
			stored := d.labelBlock[:n:n]
			d.labelBlock = d.labelBlock[n:]
			if len(d.pointBlock) == 0 {
				d.pointBlock = make([]points.Point, 128)
			}
			d.pointBlock[0] = point
			data := d.pointBlock[:1:1]
			d.pointBlock = d.pointBlock[1:]
			d.app.gauges = append(d.app.gauges, otlpGaugeSeries{labels: stored, data: data})
			return true
		}
		row := &d.app.gauges[idx]
		if slices.Equal(row.labels, labels) {
			row.data = append(row.data, point)
			return true
		}
	}
}

func (d *otlpGaugeDecoder) attribute(entry []byte) bool {
	key, val, ok := otlpGaugeAttribute(entry)
	if !ok {
		return false
	}
	if string(key) == prom.NameLabel {
		return true
	}
	var label *otlpGaugeLabel
	pos := len(d.labels)
	if pos < len(d.labelOrder) {
		label = d.labelOrder[pos]
	}
	if label == nil || label.raw != string(key) {
		d.orderChanged = true
		label = d.labelNames[string(key)]
		if label == nil {
			if !utf8.Valid(key) {
				return false
			}
			raw := string(key)
			name, err := d.labelNamer.Build(raw)
			if err != nil {
				return false
			}
			label = &otlpGaugeLabel{raw: raw, name: name}
			d.labelNames[raw] = label
		}
		if pos < len(d.labelOrder) {
			d.labelOrder[pos] = label
		}
	}
	if label.lastValue != string(val) {
		if !utf8.Valid(val) {
			return false
		}
		label.lastValue = unsafe.String(unsafe.SliceData(val), len(val))
	}
	d.labels = append(d.labels, prom.Label{Name: label.name, Value: label.lastValue})
	return true
}
