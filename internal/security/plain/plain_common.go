package plain

const (
	plainHelloPrefix    = "\x05HELLO"
	plainHelloPrefixLen = len(plainHelloPrefix)

	plainWelcomePrefix    = "\x07WELCOME"
	plainWelcomePrefixLen = len(plainWelcomePrefix)

	plainInitiatePrefix    = "\x08INITIATE"
	plainInitiatePrefixLen = len(plainInitiatePrefix)

	plainReadyPrefix    = "\x05READY"
	plainReadyPrefixLen = len(plainReadyPrefix)

	plainErrorPrefix    = "\x05ERROR"
	plainErrorPrefixLen = len(plainErrorPrefix)

	plainBriefLenSize = 1
)
