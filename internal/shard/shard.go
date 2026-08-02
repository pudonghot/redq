package shard

import (
	"fmt"
	"hash/crc32"
)

func Select(key string, shardCount int) (int, error) {
	if key == "" {
		return 0, fmt.Errorf("shard key must not be empty")
	}
	if shardCount <= 0 {
		return 0, fmt.Errorf("shard count must be greater than 0")
	}
	return int(crc32.ChecksumIEEE([]byte(key)) % uint32(shardCount)), nil
}
