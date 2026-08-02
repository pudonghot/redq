package rediskey

import (
	"fmt"
	"regexp"
	"strings"
)

const DefaultNamespace = "redq"

var namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

type Builder struct {
	Namespace string
}

type ShardKeys struct {
	Delay   string
	Payload string
	Stream  string
	DLQ     string
	Lease   string
	Meta    string
}

func NewBuilder(namespace string) Builder {
	if namespace == "" {
		namespace = DefaultNamespace
	}
	return Builder{Namespace: namespace}
}

func (b Builder) ForShard(queue string, shard int) (ShardKeys, error) {
	if err := validateName("namespace", b.Namespace); err != nil {
		return ShardKeys{}, err
	}
	if err := validateName("queue", queue); err != nil {
		return ShardKeys{}, err
	}
	if shard < 0 {
		return ShardKeys{}, fmt.Errorf("invalid shard: must be greater than or equal to 0")
	}

	prefix := fmt.Sprintf("%s:{%s:%d}", b.Namespace, queue, shard)
	return ShardKeys{
		Delay:   prefix + ":delay",
		Payload: prefix + ":payload",
		Stream:  prefix + ":stream",
		DLQ:     prefix + ":dlq",
		Lease:   prefix + ":lease",
		Meta:    prefix + ":meta",
	}, nil
}

func HashTag(key string) (string, bool) {
	open := strings.IndexByte(key, '{')
	if open < 0 {
		return "", false
	}
	close := strings.IndexByte(key[open+1:], '}')
	if close <= 0 {
		return "", false
	}
	return key[open+1 : open+1+close], true
}

func validateName(field string, name string) error {
	if !namePattern.MatchString(name) {
		return fmt.Errorf("invalid %s: must match %s", field, namePattern.String())
	}
	return nil
}
