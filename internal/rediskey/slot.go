package rediskey

const clusterSlotCount = 16384

func ClusterSlot(key string) int {
	if tag, ok := HashTag(key); ok {
		key = tag
	}

	var crc uint16
	for _, b := range []byte(key) {
		crc ^= uint16(b) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return int(crc % clusterSlotCount)
}
