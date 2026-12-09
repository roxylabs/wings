package shield

import (
	"testing"
	"time"

	"github.com/pterodactyl/wings/environment"
)

func TestDetectorRequiresSustainedTraffic(t *testing.T) {
	d := NewDetector()
	start := time.Unix(100, 0)
	var alert *Alert
	for i := 0; i <= 10; i++ {
		stats := environment.Stats{Network: environment.NetworkStats{
			RxBytes: uint64(i) * 80 * 1024 * 1024,
		}}
		alert = d.Observe("server-1", stats, start.Add(time.Duration(i)*time.Second))
	}
	if alert == nil {
		t.Fatal("expected sustained traffic alert")
	}
	if alert.ServerID != "server-1" {
		t.Fatalf("unexpected server id: %s", alert.ServerID)
	}
}

func TestDetectorIgnoresSingleSpike(t *testing.T) {
	d := NewDetector()
	start := time.Unix(200, 0)
	d.Observe("server-1", environment.Stats{}, start)
	alert := d.Observe("server-1", environment.Stats{Network: environment.NetworkStats{RxBytes: 80 * 1024 * 1024}}, start.Add(time.Second))
	if alert != nil {
		t.Fatal("single high-throughput sample must not trigger an alert")
	}
}

func TestDetectorHandlesCounterReset(t *testing.T) {
	d := NewDetector()
	start := time.Unix(300, 0)
	d.Observe("server-1", environment.Stats{Network: environment.NetworkStats{RxBytes: 100}}, start)
	if alert := d.Observe("server-1", environment.Stats{}, start.Add(time.Second)); alert != nil {
		t.Fatal("counter reset must establish a new baseline")
	}
}
