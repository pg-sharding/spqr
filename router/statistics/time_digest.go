package statistics

import (
	"time"

	"github.com/caio/go-tdigest"
)

const statsInterval = 3 * time.Second

// TimeDigest is protected by the statistics lock. Idle clients rotate on read.
type TimeDigest struct {
	start   time.Time
	current *tdigest.TDigest
	recent  *tdigest.TDigest
	count   uint64
}

func (d *TimeDigest) rotate() {
	start := time.Now().Truncate(statsInterval)
	if start.Equal(d.start) {
		return
	}
	d.recent = nil
	if start.Sub(d.start) == statsInterval {
		d.recent = d.current
	}
	d.start = start
	d.current = nil
}

func (d *TimeDigest) Add(value float64) error {
	d.rotate()
	if d.current == nil {
		d.current, _ = tdigest.New()
	}
	if err := d.current.Add(value); err != nil {
		return err
	}
	// Extend the previous window in place to avoid merging on every SHOW.
	if d.recent != nil {
		if err := d.recent.Add(value); err != nil {
			return err
		}
	}
	d.count++
	return nil
}

func (d *TimeDigest) Quantile(q float64) float64 {
	d.rotate()
	if d.recent != nil {
		return d.recent.Quantile(q)
	}
	if d.current != nil {
		return d.current.Quantile(q)
	}
	return 0
}
