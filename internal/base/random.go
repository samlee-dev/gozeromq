package base

import "math/rand/v2"

// SeedRandom seeds the random number generator.
func SeedRandom() {
}

// GenerateRandom generates a random value.
func GenerateRandom() uint32 {
	return rand.Uint32()
}

// RandomOpen initialises the crypto library, if needed.
func RandomOpen() {
}

// RandomClose closes the crypto library, if needed.
func RandomClose() {
}
