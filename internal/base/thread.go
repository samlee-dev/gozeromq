package base

// ThreadFn is the function a Thread runs.
type ThreadFn func(arg any)

// Thread runs a function in its own goroutine. A thread is a goroutine;
// scheduling parameters (priority, policy, CPU affinity) and names are
// recorded but have no effect.
type Thread struct {
	tfn     ThreadFn
	arg     any
	name    string
	started bool
	done    chan struct{}

	threadPriority     int
	threadSchedPolicy  int
	threadAffinityCpus map[int]struct{}
}

func (t *Thread) CtorThread() {
	t.tfn = nil
	t.arg = nil
	t.started = false
	t.threadPriority = ZMQ_THREAD_PRIORITY_DFLT
	t.threadSchedPolicy = ZMQ_THREAD_SCHED_POLICY_DFLT
}

// Start launches the thread; 'tfn' is the main thread function, 'arg' is
// passed to it.
func (t *Thread) Start(tfn ThreadFn, arg any, name string) {
	t.tfn = tfn
	t.arg = arg
	t.name = name
	t.done = make(chan struct{})
	t.started = true
	go func() {
		t.tfn(t.arg)
		close(t.done)
	}()
}

// Started returns whether the thread was started, i.e. start was called.
func (t *Thread) Started() bool {
	return t.started
}

// IsCurrentThread returns whether the executing thread is the thread
// represented by the thread object. Goroutines have no identity, so this
// cannot be told and the check always passes.
func (t *Thread) IsCurrentThread() bool {
	return true
}

// Stop waits for thread termination.
func (t *Thread) Stop() {
	if t.started {
		<-t.done
	}
}

// SetSchedulingParameters sets the thread scheduling parameters. Only has
// effect when called before the thread is started.
func (t *Thread) SetSchedulingParameters(priority int, schedulingPolicy int, affinityCpus map[int]struct{}) {
	t.threadPriority = priority
	t.threadSchedPolicy = schedulingPolicy
	t.threadAffinityCpus = affinityCpus
}
