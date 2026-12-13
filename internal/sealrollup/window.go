package sealrollup

// closed reports whether the complete half-open interval ends by the
// checkpoint fence. Subtraction keeps the end check independent of overflow.
func closed(start, step, fence int64) bool {
	return start > 0 && start <= fence-step
}

// rollWindows visits each occupied, fully retained, closed window once. A
// window with insufficient coverage leaves any existing destination cell in
// place. src is ordered and has exactly one value per occupied source slot.
func rollWindows(method Method, xff float32, fine, coarse Archive, now, fence int64, src []Sample, emit func(Sample)) {
	oldest := now - fine.Step*fine.Count
	width := float32(coarse.Step / fine.Step)
	for first := 0; first < len(src); {
		start := align(src[first].Time, coarse.Step)
		last := first + 1
		for last < len(src) && src[last].Time-start < coarse.Step {
			last++
		}
		if closed(start, coarse.Step, fence) && start >= oldest &&
			float32(last-first)/width >= xff {
			emit(Sample{Time: start, Bits: aggregateBits(method, src[first:last])})
		}
		first = last
	}
}
