package util

import (
	"github.com/gofrs/uuid/v5"
)

func NewUUID() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", err
	}

	return uuidToStr(id.Bytes()), nil
}

func uuidToStr(uuid []byte) string {
	size := len(uuid)
	dist := make([]byte, size*2)
	hexTable := "0123456789abcdef"

	for i := 0; i < size; i++ {
		c := uuid[i]
		dist[i*2] = hexTable[c>>4]
		dist[i*2+1] = hexTable[c&0x0f]
	}

	return string(dist)
}
