package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jmjlabs/net-socat/internal/demo"
	"github.com/jmjlabs/net-socat/internal/relay"
	"github.com/jmjlabs/net-socat/internal/spec"
)

func main() {
	args := os.Args[1:]
	opts := relay.BridgeOptions{
		Direction: relay.Bidirectional,
	}
	var positional []string

	for i := 0; i < len(args); i++ {
		a := args[i]
		switch a {
		case "-demo", "--demo":
			if err := demo.RunCLI(os.Stdout); err != nil {
				os.Exit(1)
			}
			return
		case "-u":
			opts.Direction = relay.LeftToRight
		case "-U":
			opts.Direction = relay.RightToLeft
		case "-x":
			opts.HexTrace = os.Stderr
		case "-T":
			i++
			if i >= len(args) {
				fmt.Fprintln(os.Stderr, "net-socat: missing timeout seconds for -T")
				os.Exit(2)
			}
			secs, err := strconv.ParseFloat(args[i], 64)
			if err != nil || secs <= 0 {
				fmt.Fprintln(os.Stderr, "net-socat: -T requires positive seconds")
				os.Exit(2)
			}
			opts.IdleTimeout = time.Duration(secs * float64(time.Second))
		default:
			if strings.HasPrefix(a, "-") && a != "-" {
				fmt.Fprintf(os.Stderr, "net-socat: unknown flag %s\n", a)
				os.Exit(2)
			}
			positional = append(positional, a)
		}
	}

	if len(positional) != 2 {
		fmt.Fprintln(os.Stderr, "usage: net-socat [-u|-U] [-x] [-T sec] <address1> <address2>")
		os.Exit(2)
	}

	leftEp, err := spec.Parse(positional[0])
	if err != nil {
		fmt.Fprintf(os.Stderr, "net-socat: invalid left address: %v\n", err)
		os.Exit(2)
	}
	rightEp, err := spec.Parse(positional[1])
	if err != nil {
		fmt.Fprintf(os.Stderr, "net-socat: invalid right address: %v\n", err)
		os.Exit(2)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var stdin io.Reader = os.Stdin
	var stdout io.Writer = os.Stdout
	if _, err := relay.Run(ctx, leftEp, rightEp, stdin, stdout, opts); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(os.Stderr, "net-socat: %v\n", err)
		os.Exit(1)
	}
}
