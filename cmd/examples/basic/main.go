package main

import (
	"fmt"
	"log"

	"github.com/pudonghot/redq"
)

func main() {
	config := redq.DefaultConfig()
	if err := config.Validate(); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("redq namespace=%s queues=%d\n", config.Namespace, len(config.Queues))
}
