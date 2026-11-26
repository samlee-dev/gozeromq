package base

// Compile-time settings.
const (
	//  Number of new messages in message pipe needed to trigger new memory
	//  allocation. Setting this parameter to 256 decreases the impact of
	//  memory allocation by approximately 99.6%
	MessagePipeGranularity = 256

	//  Commands in pipe per allocation event.
	CommandPipeGranularity = 16

	//  Determines how often does socket poll for new commands when it
	//  still has unprocessed messages to handle. Thus, if it is set to 100,
	//  socket will process 100 inbound messages before doing the poll.
	//  If there are no unprocessed messages available, poll is done
	//  immediately. Decreasing the value trades overall latency for more
	//  real-time behaviour (less latency peaks).
	InboundPollRate = 100

	//  Maximal delta between high and low watermark.
	MaxWmDelta = 1024

	//  Maximum number of events the I/O thread can process in one go.
	MaxIoEvents = 256

	//  Maximal batch size of packets forwarded by a ZMQ proxy.
	//  Increasing this value improves throughput at the expense of
	//  latency and fairness.
	ProxyBurstSize = 1000

	//  Maximal delay to process command in API thread (in CPU ticks).
	//  3,000,000 ticks equals to 1 - 2 milliseconds on current CPUs.
	//  Note that delay is only applied when there is continuous stream of
	//  messages to process. If not so, commands are processed immediately.
	MaxCommandDelay = 3000000

	//  Low-precision clock precision in CPU ticks. 1ms. Value of 1000000
	//  should be OK for CPU frequencies above 1GHz. If should work
	//  acceptably for slower CPUs though.
	ClockPrecision = 1000000

	//  On some OSes the signaler has to be emulated using a TCP
	//  connection. In such cases following port is used.
	//  If 0, it lets the OS choose a free port without requiring use of a
	//  global mutex. The original implementation of a Windows signaler
	//  socket used port 5905 instead of letting the OS choose a free port.
	//  https://github.com/zeromq/libzmq/issues/1542
	SignalerPort = 0
)
