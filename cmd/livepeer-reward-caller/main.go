package main

import (
	"fmt"
	"os"

	"github.com/livepeer/node/rewardcaller"
)

func main() {
	if err := rewardcaller.Root(os.Stdout, os.Stderr).Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}
