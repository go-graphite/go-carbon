package sealrollup

import (
	"fmt"
	"math"
)

type Method uint32

const (
	Average Method = iota + 1
	Sum
	Last
	Max
	Min
	First
)

type Archive struct{ Step, Count int64 }

type Config struct {
	Archives     []Archive
	Method       Method
	XFilesFactor float32
}

func (c Config) Validate() error {
	if len(c.Archives) == 0 {
		return fmt.Errorf("no archives")
	}
	if c.Method < Average || c.Method > First {
		return fmt.Errorf("unsupported aggregation method %d", c.Method)
	}
	if math.IsNaN(float64(c.XFilesFactor)) || c.XFilesFactor < 0 || c.XFilesFactor > 1 {
		return fmt.Errorf("invalid xFilesFactor")
	}
	for i, a := range c.Archives {
		if a.Step <= 0 || a.Count <= 0 || a.Step > math.MaxInt32/a.Count {
			return fmt.Errorf("invalid retention for archive %d", i)
		}
		if i > 0 {
			fine := c.Archives[i-1]
			if a.Step <= fine.Step || a.Step%fine.Step != 0 ||
				a.Step*a.Count <= fine.Step*fine.Count || a.Step/fine.Step > fine.Count {
				return fmt.Errorf("invalid retention ladder at archive %d", i)
			}
		}
	}
	return nil
}

func align(t, step int64) int64 { return t - t%step }

func (a Archive) slot(t int64) int64 { return t / a.Step % a.Count }
