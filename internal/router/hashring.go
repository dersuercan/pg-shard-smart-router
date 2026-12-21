package router

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
)

type vnode struct {
	hash    uint64
	shardID string
}

type HashRing struct {
	ring []vnode
}

func NewHashRing(virtualNodes int, shardIDs ...string) *HashRing {
	if virtualNodes <= 0 {
		virtualNodes = 128
	}
	ring := make([]vnode, 0, len(shardIDs)*virtualNodes)
	for _, shardID := range shardIDs {
		for i := 0; i < virtualNodes; i++ {
			ring = append(ring, vnode{
				hash:    hashKey(fmt.Sprintf("%s#%d", shardID, i)),
				shardID: shardID,
			})
		}
	}
	sort.Slice(ring, func(i, j int) bool {
		return ring[i].hash < ring[j].hash
	})
	return &HashRing{ring: ring}
}

func (h *HashRing) Get(key string) (string, bool) {
	if len(h.ring) == 0 {
		return "", false
	}
	target := hashKey(key)
	idx := sort.Search(len(h.ring), func(i int) bool {
		return h.ring[i].hash >= target
	})
	if idx == len(h.ring) {
		idx = 0
	}
	return h.ring[idx].shardID, true
}

func hashKey(s string) uint64 {
	sum := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}
