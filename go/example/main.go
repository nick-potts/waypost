package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"waypost.local/sdk"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	node := waypost.Open(os.Args[1])
	change, err := node.Begin(ctx, "banner", 0, "Open for business", []string{"east", "west"})
	if err != nil {
		log.Fatal(err)
	}
	if err := node.Wait(ctx, change); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Version %d installed on both machines\n", change.Version)
}
