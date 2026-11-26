package timers

import (
	"slices"
	"sort"

	"github.com/samlee-dev/gozeromq/internal/base"
)

// TimersTimerFn is the handler of a timer.
type TimersTimerFn func(timerId int, arg any)

// Timers is a set of timers driven by Execute.
type Timers struct {
	//  Used to check whether the object is a timers class.
	tag uint32

	nextTimerId int

	//  Clock instance.
	clock base.Clock

	timers TimersTimersmap

	cancelledTimers map[int]struct{}
}

// TimersTimer is a timer of a Timers set.
type TimersTimer struct {
	timerId int
	//  Converted to uint64 where it is added to a time, so that a negative
	//  interval wraps around.
	interval int
	handler  TimersTimerFn
	arg      any
}

// TimersTimersmapValue is an element of a TimersTimersmap. A pointer to it is
// an iterator, nil being End ().
type TimersTimersmapValue struct {
	first  uint64
	second TimersTimer

	//  The rank of the insertion of the element in its map. The
	//  elements of a multimap that have the same key are in the order of
	//  their insertion, so that (first, rank) is the place of the element
	//  in the map. An iterator still knows its place after its element was
	//  erased, see Execute.
	rank uint64
}

// TimersTimersmap is a multimap from expiry time to timer: a slice kept
// sorted by key, in which a new element goes after the elements that have the
// same key. The elements are pointers so that an iterator stays valid when
// other elements are inserted or erased.
type TimersTimersmap struct {
	elements []*TimersTimersmapValue

	//  Number of elements inserted so far.
	inserted uint64
}

// index returns the index of the place of it: the one of its element or,
// if that was erased, of the first element that followed it.
func (tt *TimersTimersmap) index(it *TimersTimersmapValue) int {
	if it == nil {
		return len(tt.elements)
	}
	return sort.Search(len(tt.elements), func(i int) bool {
		element := tt.elements[i]
		return element.first > it.first ||
			(element.first == it.first && element.rank >= it.rank)
	})
}

func (tt *TimersTimersmap) Begin() *TimersTimersmapValue {
	if len(tt.elements) == 0 {
		return nil
	}
	return tt.elements[0]
}

func (tt *TimersTimersmap) End() *TimersTimersmapValue {
	return nil
}

// Next returns the iterator that follows it.
func (tt *TimersTimersmap) Next(it *TimersTimersmapValue) *TimersTimersmapValue {
	i := tt.index(it)
	if i < len(tt.elements) && tt.elements[i] == it {
		i++
	}
	if i >= len(tt.elements) {
		return nil
	}
	return tt.elements[i]
}

// Contains tells whether the element of it is in the map: false once it was
// erased.
func (tt *TimersTimersmap) Contains(it *TimersTimersmapValue) bool {
	i := tt.index(it)
	return i < len(tt.elements) && tt.elements[i] == it
}

func (tt *TimersTimersmap) Insert(first uint64, second TimersTimer) {
	tt.inserted++
	value := &TimersTimersmapValue{first: first, second: second, rank: tt.inserted}
	//  After the elements that have the same key.
	i := sort.Search(len(tt.elements), func(i int) bool {
		return tt.elements[i].first > first
	})
	tt.elements = slices.Insert(tt.elements, i, value)
}

func (tt *TimersTimersmap) Erase(it *TimersTimersmapValue) {
	i := tt.index(it)
	if i < len(tt.elements) && tt.elements[i] == it {
		tt.elements = slices.Delete(tt.elements, i, i+1)
	}
}

// EraseRange erases the elements from first up to, not including, last.
func (tt *TimersTimersmap) EraseRange(first *TimersTimersmapValue, last *TimersTimersmapValue) {
	i := tt.index(first)
	j := tt.index(last)
	if i < j {
		tt.elements = slices.Delete(tt.elements, i, j)
	}
}

// FindIf returns the first element for which pred is true, End () if there
// is no such element.
func (tt *TimersTimersmap) FindIf(pred func(entry *TimersTimersmapValue) bool) *TimersTimersmapValue {
	for _, element := range tt.elements {
		if pred(element) {
			return element
		}
	}
	return tt.End()
}

// NewTimers allocates and initialises a timers object.
func NewTimers() *Timers {
	t := &Timers{}
	t.CtorTimers()
	return t
}

func (t *Timers) CtorTimers() {
	t.tag = 0xCAFEDADA
	t.nextTimerId = 0
	t.clock.CtorClock()
	t.cancelledTimers = make(map[int]struct{})
}

func (t *Timers) Delete() {
	//  Mark the timers as dead
	t.tag = 0xdeadbeef
}

// CheckTag returns false if object is not a timers class.
func (t *Timers) CheckTag() bool {
	return t.tag == 0xCAFEDADA
}

// Add adds timer to the set, timer repeats forever, or until cancel is
// called. Returns a timer_id that is used to cancel the timer. Returns -1
// and an error if there was an error.
func (t *Timers) Add(interval int, handler TimersTimerFn, arg any) (int, error) {
	if handler == nil {
		return -1, base.EFAULT
	}

	when := t.clock.NowMs() + uint64(interval)
	t.nextTimerId++
	timer := TimersTimer{t.nextTimerId, interval, handler, arg}
	t.timers.Insert(when, timer)

	return timer.timerId, nil
}

// timersMatchById returns a predicate that matches the element of the timer
// timerId.
func timersMatchById(timerId int) func(entry *TimersTimersmapValue) bool {
	return func(entry *TimersTimersmapValue) bool {
		return entry.second.timerId == timerId
	}
}

// Cancel cancels a timer. Returns nil on success and an error on error.
func (t *Timers) Cancel(timerId int) error {
	// check first if timer exists at all
	if t.timers.End() == t.timers.FindIf(timersMatchById(timerId)) {
		return base.EINVAL
	}

	// check if timer was already canceled
	if _, found := t.cancelledTimers[timerId]; found {
		return base.EINVAL
	}

	t.cancelledTimers[timerId] = struct{}{}

	return nil
}

// SetInterval sets the interval of the timer. This method is slow,
// cancelling exsting and adding a new timer yield better performance.
// Returns nil on success and an error on error.
func (t *Timers) SetInterval(timerId int, interval int) error {
	end := t.timers.End()
	it := t.timers.FindIf(timersMatchById(timerId))
	if it != end {
		timer := it.second
		timer.interval = interval
		when := t.clock.NowMs() + uint64(interval)
		t.timers.Erase(it)
		t.timers.Insert(when, timer)

		return nil
	}

	return base.EINVAL
}

// Reset resets the timer. This method is slow, cancelling exsting and
// adding a new timer yield better performance. Returns nil on success and
// an error on error.
func (t *Timers) Reset(timerId int) error {
	end := t.timers.End()
	it := t.timers.FindIf(timersMatchById(timerId))
	if it != end {
		timer := it.second
		when := t.clock.NowMs() + uint64(timer.interval)
		t.timers.Erase(it)
		t.timers.Insert(when, timer)

		return nil
	}

	return base.EINVAL
}

// cancelledTimersErase removes timerId from the cancelled timers and returns
// the number of elements erased.
func (t *Timers) cancelledTimersErase(timerId int) int {
	if _, found := t.cancelledTimers[timerId]; found {
		delete(t.cancelledTimers, timerId)
		return 1
	}
	return 0
}

// Timeout returns the time in millisecond until the next timer. Returns -1
// if no timer is due.
func (t *Timers) Timeout() int {
	now := t.clock.NowMs()
	res := -1

	begin := t.timers.Begin()
	end := t.timers.End()
	it := begin
	for ; it != end; it = t.timers.Next(it) {
		if 0 == t.cancelledTimersErase(it.second.timerId) {
			//  Live timer, lets return the timeout
			res = max(int(int64(it.first-now)), 0)
			break
		}
	}

	//  Remove timed-out timers
	t.timers.EraseRange(begin, it)

	return res
}

// Execute executes timers. Return nil if all succeed and an error if error.
func (t *Timers) Execute() error {
	now := t.clock.NowMs()

	begin := t.timers.Begin()
	end := t.timers.End()
	it := t.timers.Begin()
	for ; it != end; it = t.timers.Next(it) {
		if 0 == t.cancelledTimersErase(it.second.timerId) {
			//  Timer is not cancelled

			//  Map is ordered, if we have to wait for current timer we can stop.
			if it.first > now {
				break
			}

			timer := &it.second

			timer.handler(timer.timerId, timer.arg)

			//  A handler that sets the interval of its own timer, or resets
			//  it, erases the element 'it' and 'timer' refer to. The timer is
			//  then left where the handler has put it, instead of being
			//  inserted a second time, and the iteration goes on from the
			//  place it had.
			if !t.timers.Contains(it) {
				continue
			}

			t.timers.Insert(now+uint64(timer.interval), *timer)
		}
	}
	//  The same goes for 'begin', when a handler has erased it: the range
	//  starts at the place it had.
	t.timers.EraseRange(begin, it)

	return nil
}
