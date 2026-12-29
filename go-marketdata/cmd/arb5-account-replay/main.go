// Offline, normalized account captures only. One file per simulated connection.
package main

import (
	"github.com/lavinzco/fhft/go-marketdata/internal/accountstream"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		os.Exit(2)
	}
	for i, path := range os.Args[1:] {
		f, err := os.Open(path)
		if err != nil {
			os.Exit(1)
		}
		err = accountstream.Session(f, os.Stdout, uint64(i+1))
		f.Close()
		if err != nil {
			os.Exit(1)
		}
	}
}
