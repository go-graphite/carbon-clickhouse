package uploader

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
)

func TestPrewriteFraction(t *testing.T) {
	const names = 10000

	if prewriteFraction("some.series.name") != prewriteFraction("some.series.name") {
		t.Fatalf("prewriteFraction() is not stable for the same name")
	}
	if prewriteFraction("a") == prewriteFraction("b") {
		t.Errorf("prewriteFraction() returns the same value for different names")
	}

	sum := 0.0
	for i := 0; i < names; i++ {
		name := fmt.Sprintf("carbon.agents.host%d.processes.%d", i, i)
		f := prewriteFraction(name)
		if f < 0 || f >= 1 {
			t.Fatalf("prewriteFraction(%q) = %f, want [0,1)", name, f)
		}
		sum += f
	}
	mean := sum / float64(names)
	if mean < 0.45 || mean > 0.55 {
		t.Errorf("prewriteFraction() mean = %f, want within 0.45..0.55", mean)
	}
}

func TestPrewriteDue(t *testing.T) {
	t.Run("utc", func(t *testing.T) {
		RowBinary.SetUTCDate()
		t.Cleanup(RowBinary.SetDefaultDate)
		prewriteDueCases(t)
	})
	t.Run("local", func(t *testing.T) {
		RowBinary.SetDefaultDate()
		prewriteDueCases(t)
	})
}

func prewriteDueCases(t *testing.T) {
	const window = time.Hour

	name := "carbon.agents.host.prewrite.measurement.counter"
	off := uint32(prewriteFraction(name) * window.Seconds())

	// boundary is the first timestamp whose day (per TimestampToDays, the
	// same function used for the Date column) is greater than today's
	boundary := prewriteNextBoundary(t)
	baseDays := RowBinary.TimestampToDays(uint32(time.Now().Unix()))
	if days := RowBinary.TimestampToDays(boundary); days != baseDays+1 {
		t.Fatalf("prewriteNextBoundary() day = %d, want %d", days, baseDays+1)
	}

	// now is 60 seconds before the day boundary
	now := time.Unix(int64(boundary)-60, 0)
	nowTs := uint32(now.Unix())
	days := RowBinary.TimestampToDays(nowTs)

	// the series is due exactly at its slot boundary-off
	if !prewriteDue(name, boundary-off, days, window, now) {
		t.Errorf("prewriteDue(%q, boundary-off) = false, want true", name)
	}
	// ...but not one second before it
	if prewriteDue(name, boundary-off-1, days, window, now) {
		t.Errorf("prewriteDue(%q, boundary-off-1) = true, want false", name)
	}
	// never due anywhere earlier in the day
	if prewriteDue(name, boundary-3601, days, window, now) {
		t.Errorf("prewriteDue(%q, boundary-3601) = true, want false", name)
	}
	// a zero window disables pre-writing
	if prewriteDue(name, boundary-off, days, 0, now) {
		t.Errorf("prewriteDue with window 0 = true, want false")
	}
	// backfilled points never pre-write, even if the slot had passed
	if prewriteDue(name, nowTs-7200, days, window, now) {
		t.Errorf("prewriteDue for a backfilled point (now-2h) = true, want false")
	}
}

// prewriteNextBoundary scans forward from now for the first timestamp whose
// TimestampToDays is greater than the day of now.
func prewriteNextBoundary(t *testing.T) uint32 {
	t.Helper()
	base := uint32(time.Now().Unix())
	baseDays := RowBinary.TimestampToDays(base)
	ts := base
	for RowBinary.TimestampToDays(ts) == baseDays {
		ts++
	}
	return ts
}

// findPrewriteTestNames scans candidate names "prefix<i>suffix" and returns
// one whose pre-write fraction is > 0.6 (due, with a 1h window and a point
// timestamped 30 minutes before the day boundary) and one whose fraction is
// < 0.4 (not due). The fraction is checked directly, so the caller controls
// where the boundary and window are; candidates are expected to have roughly
// uniform fractions.
func findPrewriteTestNames(t *testing.T, prefix, suffix string) (dueName, notDueName string) {
	t.Helper()
	for i := 0; dueName == "" || notDueName == ""; i++ {
		name := prefix + strconv.Itoa(i) + suffix
		f := prewriteFraction(name)
		switch {
		case f > 0.6 && dueName == "":
			dueName = name
		case f < 0.4 && notDueName == "":
			notDueName = name
		}
	}
	return dueName, notDueName
}
