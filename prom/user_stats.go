package prom

// UserStats is local intake telemetry. Rates are omitted when unavailable.
// NumSeries describes the intake head. The sealed census is available separately.
type UserStats struct {
	IngestionRate     *float64 `json:"ingestionRate,omitempty"`
	NumSeries         uint64   `json:"numSeries"`
	APIIngestionRate  *float64 `json:"APIIngestionRate,omitempty"`
	RuleIngestionRate *float64 `json:"RuleIngestionRate,omitempty"`
}
