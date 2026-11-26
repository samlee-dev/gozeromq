package core

// IPollEvents is the interface to be exposed by object that want to be
// notified about events on file descriptors.
type IPollEvents interface {
	// Called by I/O thread when file descriptor is ready for reading.
	InEvent()

	// Called by I/O thread when file descriptor is ready for writing.
	OutEvent()

	// Called when timer expires.
	TimerEvent(id int)
}
