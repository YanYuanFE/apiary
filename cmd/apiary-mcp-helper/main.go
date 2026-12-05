package main

import (
	"log"
	"os"

	"github.com/apiary-dev/apiary/internal/claudebridge"
)

func main() {
	if err := claudebridge.RunMCP(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		log.Fatalf("apiary-mcp-helper: %v", err)
	}
}
