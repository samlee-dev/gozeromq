package base

import "time"

var clockStart = time.Now()

// Clock provides low and high precision timestamps.
type Clock struct {
	//  TSC timestamp of when last time measurement was made.
	lastTsc uint64

	//  Physical time corresponding to the TSC above (in milliseconds).
	lastTime uint64
}

func (c *Clock) CtorClock() {
	c.lastTsc = ClockRdtsc()
	c.lastTime = ClockNowUs() / 1000
}

// ClockRdtsc stands for the CPU's timestamp counter. There is no access to it
// from Go, so it is derived from the monotonic clock, with the two properties
// the callers rely on: it counts about 3 ticks per nanosecond, as a 3 GHz CPU
// does (MaxCommandDelay and ClockPrecision are expressed in ticks), and it
// does not start near zero (a socket compares it with a last-seen value that
// is initially 0).
func ClockRdtsc() uint64 {
	return uint64(time.Since(clockStart))*3 + 1<<40
}

// ClockNowUs returns a high precision timestamp, in microseconds.
func ClockNowUs() uint64 {
	return uint64(time.Since(clockStart) / time.Microsecond)
}

// NowMs is a low precision timestamp. In tight loops generating it can be
// 10 to 100 times faster than the high precision timestamp.
func (c *Clock) NowMs() uint64 {
	tsc := ClockRdtsc()

	//  If TSC is not supported, get precise time and chop off the
	//  microseconds.
	if tsc == 0 {
		return ClockNowUs() / 1000
	}

	//  If TSC haven't jumped back (in case of migration to a different
	//  CPU core) and if not too much time elapsed since last measurement,
	//  we can return cached time value.
	if tsc-c.lastTsc <= (ClockPrecision/2) && tsc >= c.lastTsc {
		return c.lastTime
	}

	c.lastTsc = tsc
	c.lastTime = ClockNowUs() / 1000
	return c.lastTime
}
