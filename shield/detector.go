package shield

import (
	"sync"
	"time"

	"github.com/pterodactyl/wings/environment"
)

// Alert describes a sustained network-rate anomaly. It is deliberately not
// classified as an attack: legitimate workloads can also produce high traffic.
type Alert struct {
	ServerID string
	RxBytesPerSecond float64
	TxBytesPerSecond float64
	ObservedAt time.Time
}

type sample struct {
	at time.Time
	rx uint64
	tx uint64
	high int
	cool int
	alerted bool
}

// Detector uses the resource stream already collected by Wings. It performs
// no Docker polling, process spawning, disk scans, or additional network calls.
type Detector struct {
	mu sync.Mutex
	threshold float64
	required int
	states map[string]sample
}

func NewDetector() *Detector {
	return &Detector{
		threshold: 64 * 1024 * 1024, // 64 MiB/s in either direction.
		required: 10, // Require sustained evidence across multiple stats events.
		states: make(map[string]sample),
	}
}

// Observe returns an alert only after sustained high throughput. The first
// sample establishes a baseline; counter resets are handled without alerting.
func (d *Detector) Observe(id string, stats environment.Stats, now time.Time) *Alert {
	d.mu.Lock()
	defer d.mu.Unlock()

	prev, ok := d.states[id]
	if !ok || !now.After(prev.at) || stats.Network.RxBytes < prev.rx || stats.Network.TxBytes < prev.tx {
		d.states[id] = sample{at: now, rx: stats.Network.RxBytes, tx: stats.Network.TxBytes}
		return nil
	}

	seconds := now.Sub(prev.at).Seconds()
	if seconds < 0.5 {
		return nil
	}
	rx := float64(stats.Network.RxBytes-prev.rx) / seconds
	tx := float64(stats.Network.TxBytes-prev.tx) / seconds
	high := rx >= d.threshold || tx >= d.threshold

	next := sample{at: now, rx: stats.Network.RxBytes, tx: stats.Network.TxBytes, high: prev.high, cool: prev.cool, alerted: prev.alerted}
	if high {
		next.high++
		next.cool = 0
	} else {
		next.cool++
		next.high = 0
		if next.cool >= d.required {
			next.alerted = false
		}
	}

	d.states[id] = next
	if high && next.high >= d.required && !prev.alerted {
		d.states[id] = sample{at: now, rx: stats.Network.RxBytes, tx: stats.Network.TxBytes, high: next.high, alerted: true}
		return &Alert{ServerID: id, RxBytesPerSecond: rx, TxBytesPerSecond: tx, ObservedAt: now}
	}
	return nil
}
