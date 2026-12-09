package RowBinary

import "time"

var TimestampToDays func(timestamp uint32) uint16

// UTCTimestampToDays is always UTC, but mismatch SlowTimestampToDays and need points/index/tags table rebuild (with Date recalc)
func SetUTCDate() {
	TimestampToDays = UTCTimestampToDays
}

// PrecalcTimestampToDays is broken, not always UTC, like SlowTimestampToDays, but used from start of project
func SetDefaultDate() {
	TimestampToDays = PrecalcTimestampToDays
}

var daysTimestampStart []int64

func init() {
	daysTimestampStart = make([]int64, 0)
	end := time.Now().UTC().Add(10 * 365 * 24 * time.Hour)

	t := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
	for d := 0; t.Before(end); d++ {
		daysTimestampStart = append(daysTimestampStart, dayStart(t, d))
		t = t.Add(24 * time.Hour)
	}
	SetDefaultDate()
}

// dayStart returns the first second whose local date (as SlowTimestampToDays
// sees it) is day d or later. Local midnight usually is that second, but where
// a zone transition skips midnight or a whole day, time.Date may normalize to
// a second of the previous date; search around it then.
func dayStart(t time.Time, d int) int64 {
	ts := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.Local).Unix()
	if ts > 0 && int(SlowTimestampToDays(uint32(ts))) == d && int(SlowTimestampToDays(uint32(ts-1))) < d {
		return ts
	}
	lo, hi := ts-2*86400, ts+2*86400
	if lo < 0 {
		lo = 0
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		if int(SlowTimestampToDays(uint32(mid))) >= d {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

// PrecalcTimestampToDays is broken, not always UTC, like SlowTimestampToDays
func PrecalcTimestampToDays(timestamp uint32) uint16 {
	i := int(timestamp / 86400)
	ts := int64(timestamp)

	if i < 10 || i > len(daysTimestampStart)-10 {
		// fallback to slow method
		return SlowTimestampToDays(timestamp)
	}
FindLoop:
	for {
		if ts < daysTimestampStart[i] {
			i--
			continue FindLoop
		}
		if ts >= daysTimestampStart[i+1] {
			i++
			continue FindLoop
		}
		return uint16(i)
	}
}

// SlowTimestampToDays is broken, not always UTC
func SlowTimestampToDays(timestamp uint32) uint16 {
	t := time.Unix(int64(timestamp), 0)
	return uint16(time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).Unix() / 86400)
}

// TimestampToDaysFormat is pair for SlowTimestampToDays and broken also for symmetric
func TimestampToDaysFormat(timestamp int64) string {
	t := time.Unix(timestamp, 0)
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).Format("2006-01-02")
}

// TimeToDaysFormat like TimestampDaysFormat, but for time.Time
func TimeToDaysFormat(t time.Time) string {
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).Format("2006-01-02")
}

func UTCTimestampToDays(timestamp uint32) uint16 {
	return uint16(timestamp / 86400)
}

func UTCTimestampToDaysFormat(timestamp uint32) string {
	return time.Unix(int64(timestamp), 0).UTC().Format("2006-01-02")
}
