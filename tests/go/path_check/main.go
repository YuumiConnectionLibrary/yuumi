package main

import (
	"flag"
	"fmt"

	"github.com/ilmartotch/YuumiConnectionLib/pkg/yuumi"
)

func main() {
	pipeName := flag.String("pipe-name", "yuumi-bridge", "logical transport name")
	flag.Parse()
	fmt.Print(yuumi.ResolveTransportAddress(*pipeName))
}
