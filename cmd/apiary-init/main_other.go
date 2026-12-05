//go:build !linux

package main

import "log"

func main() {
	log.Fatal("apiary-init is only supported inside Linux Hive Pod containers")
}
