package v2core

// RollupObservation describes durable rollup state. A building generation is
// invisible to readers until it completes, even when some chunks already exist.
type RollupObservation struct {
	PublishedThrough, TargetThrough int64
	PublishedChunks, BacklogNames   uint64
	PublishedBytes                  uint64
}

func observeRollups(view *ownerView) (o RollupObservation) {
	state := view.meta.Rollups
	if state == nil {
		return o
	}
	if state.Current != nil {
		o.PublishedThrough = state.Current.Through
		o.PublishedChunks = uint64(len(view.rollups.current))
		for _, chunk := range view.rollups.current {
			o.PublishedBytes += chunk.desc.Bytes
		}
	}
	if state.Building != nil {
		o.TargetThrough = state.Building.Through
		for id := range view.packed.byID {
			if id > state.Building.Cursor {
				o.BacklogNames++
			}
		}
	}
	return o
}
