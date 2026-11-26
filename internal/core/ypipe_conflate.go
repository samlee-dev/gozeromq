package core

// YpipeConflate is a pipe that keeps only the last message; like the Dbuffer
// it is built on, it only exists for messages. It implements YpipeBase[Msg].
//
// Adapter for dbuffer, to plug it in instead of a queue for the sake
// of implementing the conflate socket option, which, if set, makes
// the receiving side to discard all incoming messages but the last one.
//
// readerAwake flag is needed here to mimic ypipe delicate behaviour
// around the reader being asleep (see the 'c' pointer being nil in Ypipe)
type YpipeConflate struct {
	dbuffer     Dbuffer
	readerAwake bool
}

// NewYpipeConflate allocates and initialises a pipe.
func NewYpipeConflate() *YpipeConflate {
	yc := &YpipeConflate{}
	yc.CtorYpipeConflate()
	return yc
}

// CtorYpipeConflate initialises the pipe.
func (yc *YpipeConflate) CtorYpipeConflate() {
	yc.dbuffer.CtorDbuffer()
	yc.readerAwake = false
}

func (yc *YpipeConflate) Delete() {
	yc.dbuffer.Delete()
}

// Write: following function (write) deliberately copies uninitialised data
// when used with zmq_msg. Initialising the VSM body for non-VSM messages
// won't be good for performance.
func (yc *YpipeConflate) Write(value *Msg, incomplete bool) {
	yc.dbuffer.Write(value)
}

// Unwrite: there are no incomplete items for conflate ypipe
func (yc *YpipeConflate) Unwrite(value *Msg) bool {
	return false
}

// Flush is no-op for conflate ypipe. Reader asleep behaviour is as of the
// usual ypipe. Returns false if the reader thread is sleeping. In that case,
// caller is obliged to wake the reader up before using the pipe again.
func (yc *YpipeConflate) Flush() bool {
	return yc.readerAwake
}

// CheckRead checks whether item is available for reading.
func (yc *YpipeConflate) CheckRead() bool {
	res := yc.dbuffer.CheckRead()
	if !res {
		yc.readerAwake = false
	}

	return res
}

// Read reads an item from the pipe. Returns false if there is no value
// available.
func (yc *YpipeConflate) Read(value *Msg) bool {
	if !yc.CheckRead() {
		return false
	}

	return yc.dbuffer.Read(value)
}

// Probe applies the function fn to the first element in the pipe and returns
// the value returned by the fn. The pipe mustn't be empty or the function
// crashes.
func (yc *YpipeConflate) Probe(fn func(*Msg) bool) bool {
	return yc.dbuffer.Probe(fn)
}
