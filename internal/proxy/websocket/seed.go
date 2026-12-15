package websocket

import (
	"crypto/sha256"
	"encoding/binary"
)

const directionalSeedDomain = "eventchaos/websocket-proxy/v1/"

func deriveDirectionalSeed(
	seed int64,
	direction Direction,
) int64 {
	var seedBytes [8]byte

	binary.BigEndian.PutUint64(
		seedBytes[:],
		uint64(seed),
	)

	hash := sha256.New()

	hash.Write([]byte(directionalSeedDomain))
	hash.Write(seedBytes[:])
	hash.Write([]byte(direction))

	sum := hash.Sum(nil)

	return int64(
		binary.BigEndian.Uint64(sum[:8]),
	)
}
