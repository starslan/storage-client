package cli

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"storage-client/internal/runner"
	"strings"
)

var errUnknownCommand = errors.New("unknown command")

const defaultAddress = "127.0.0.1:3223"

// App is a CLI scaffold for the external storage client.
type App struct {
	stdout io.Writer
	stderr io.Writer
}

func New(stdout io.Writer, stderr io.Writer) *App {
	return &App{
		stdout: stdout,
		stderr: stderr,
	}
}

func (a *App) Run(args []string) error {
	address, cleanArgs, err := parseAddressFlag(args)
	if err != nil {
		return err
	}
	if len(cleanArgs) == 0 {
		return a.runLoad(address, nil)
	}

	switch strings.ToLower(cleanArgs[0]) {
	case "run":
		return a.runLoad(address, cleanArgs[1:])
	case "help", "--help", "-h":
		a.printUsage()
		return nil
	default:
		a.printUsage()
		return fmt.Errorf("%w: %s", errUnknownCommand, cleanArgs[0])
	}
}

func parseAddressFlag(args []string) (string, []string, error) {
	address := defaultAddress
	cleanArgs := make([]string, 0, len(args))

	for i := 0; i < len(args); i++ {
		if args[i] != "--addr" {
			cleanArgs = append(cleanArgs, args[i])
			continue
		}

		if i+1 >= len(args) {
			return "", nil, errors.New("flag --addr requires value")
		}

		address = strings.TrimSpace(args[i+1])
		if address == "" {
			return "", nil, errors.New("flag --addr cannot be empty")
		}
		i++
	}

	return address, cleanArgs, nil
}

func (a *App) runLoad(address string, args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(a.stderr)

	requests := fs.Int("requests", 100, "Total number of generated requests")
	workers := fs.Int("workers", 8, "Number of parallel workers")
	keySpace := fs.Int("keyspace", 20, "Number of keys used in generation")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if *requests <= 0 {
		return errors.New("flag --requests must be > 0")
	}
	if *workers <= 0 {
		return errors.New("flag --workers must be > 0")
	}
	if *keySpace <= 0 {
		return errors.New("flag --keyspace must be > 0")
	}

	_, _ = fmt.Fprintf(a.stdout, "Run started: addr=%s requests=%d workers=%d keyspace=%d\n", address, *requests, *workers, *keySpace)
	res, logs := runner.Run(runner.Config{
		Address:  address,
		Requests: *requests,
		Workers:  *workers,
		KeySpace: *keySpace,
	})

	for _, line := range logs {
		_, _ = fmt.Fprintln(a.stdout, line)
	}

	_, _ = fmt.Fprintln(a.stdout, "")
	_, _ = fmt.Fprintf(a.stdout, "Summary: total=%d success=%d failed=%d mismatches=%d duration=%s\n", res.TotalRequests, res.Success, res.Failed, res.Mismatches, res.Duration)
	if res.Mismatches == 0 && res.Failed == 0 {
		_, _ = fmt.Fprintln(a.stdout, "Status: PASS")
		return nil
	}
	_, _ = fmt.Fprintln(a.stdout, "Status: FAIL")
	return errors.New("database consistency check failed")
}

func (a *App) printUsage() {
	_, _ = fmt.Fprintln(a.stdout, "storage-client - external CLI for key-value storage")
	_, _ = fmt.Fprintln(a.stdout, "")
	_, _ = fmt.Fprintln(a.stdout, "Usage:")
	_, _ = fmt.Fprintln(a.stdout, "  storage-client [--addr host:port] run [--requests N] [--workers N] [--keyspace N]")
	_, _ = fmt.Fprintln(a.stdout, "  storage-client [--addr host:port]")
	_, _ = fmt.Fprintln(a.stdout, "")
	_, _ = fmt.Fprintln(a.stdout, "Commands:")
	_, _ = fmt.Fprintln(a.stdout, "  run                   Generate parallel mock requests and verify DB consistency")
	_, _ = fmt.Fprintln(a.stdout, "")
	_, _ = fmt.Fprintln(a.stdout, "Flags:")
	_, _ = fmt.Fprintln(a.stdout, "  --addr <host:port>    TCP address of storage server (default 127.0.0.1:3223)")
}
