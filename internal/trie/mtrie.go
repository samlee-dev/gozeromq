package trie

import (
	"github.com/samlee-dev/gozeromq/internal/core"
)

// Mtrie is a GenericMtrie of pipes.
type Mtrie = GenericMtrie[core.Pipe]
