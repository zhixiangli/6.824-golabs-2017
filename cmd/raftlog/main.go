// SPDX-License-Identifier: Apache-2.0

// Command raftlog is a streaming pretty-printer for MIT 6.5840 / 6.824 Raft
// DPrintf logs. It formats parsed lines into per-peer columns with timestamp
// deltas, optional topic filtering, and optional ANSI colors, while passing
// unrecognized lines (such as go test output) through unchanged.
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr, isTerminal(os.Stdout)))
}

func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer, stdoutIsTTY bool) int {
	fs := flag.NewFlagSet("raftlog", flag.ContinueOnError)
	fs.SetOutput(stderr)

	peers := fs.Int("peers", 3, "number of peer columns shown by -header")
	colWidth := fs.Int("col-width", 24, "spaces per peer column (0 disables indentation)")
	topics := fs.String("topics", "", "comma-separated topics to include (case-insensitive)")
	ignore := fs.String("ignore", "", "comma-separated topics to exclude (case-insensitive)")
	colorMode := fs.String("color", "auto", "ANSI color mode: auto, always, or never")
	unitStr := fs.String("unit", "ms", "unit for bare numeric timestamps: ns, us, 100us, ms, or s")
	header := fs.Bool("header", false, "print S0 S1 ... column header before the first parsed event")

	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: raftlog [flags] [file ...]")
		fmt.Fprintln(stderr, "")
		fmt.Fprintln(stderr, "Streams Raft DPrintf logs from stdin (or files) into per-peer columns")
		fmt.Fprintln(stderr, "with timestamp deltas between emitted events. Accepts lines starting")
		fmt.Fprintln(stderr, "with a timestamp (Go log date/time, HH:MM:SS, RFC3339, Go duration, or")
		fmt.Fprintln(stderr, "numeric offset) followed by a topic tag and/or peer token (S0, peer=0).")
		fmt.Fprintln(stderr, "Unrecognized lines pass through unchanged.")
		fmt.Fprintln(stderr, "")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	if *peers < 1 {
		fmt.Fprintln(stderr, "raftlog: -peers must be >= 1")
		return 2
	}
	if *colWidth < 0 {
		fmt.Fprintln(stderr, "raftlog: -col-width must be >= 0")
		return 2
	}
	unit, err := parseTimeUnit(*unitStr)
	if err != nil {
		fmt.Fprintf(stderr, "raftlog: %v\n", err)
		return 2
	}

	var useColor bool
	switch strings.ToLower(strings.TrimSpace(*colorMode)) {
	case "auto":
		useColor = stdoutIsTTY && os.Getenv("NO_COLOR") == ""
	case "always":
		useColor = true
	case "never":
		useColor = false
	default:
		fmt.Fprintf(stderr, "raftlog: invalid -color %q (want auto, always, or never)\n", *colorMode)
		return 2
	}

	fmtr := newFormatter(formatOptions{
		peers:    *peers,
		colWidth: *colWidth,
		color:    useColor,
		header:   *header,
		include:  parseTopicSet(*topics),
		exclude:  parseTopicSet(*ignore),
		unit:     unit,
	})

	files := fs.Args()
	if len(files) == 0 {
		if err := stream(stdin, stdout, fmtr); err != nil {
			fmt.Fprintf(stderr, "raftlog: %v\n", err)
			return 1
		}
		return 0
	}

	for _, name := range files {
		if name == "-" {
			if err := stream(stdin, stdout, fmtr); err != nil {
				fmt.Fprintf(stderr, "raftlog: %v\n", err)
				return 1
			}
			continue
		}
		f, err := os.Open(name)
		if err != nil {
			fmt.Fprintf(stderr, "raftlog: %v\n", err)
			return 1
		}
		streamErr := stream(f, stdout, fmtr)
		closeErr := f.Close()
		if streamErr != nil {
			fmt.Fprintf(stderr, "raftlog: %s: %v\n", name, streamErr)
			return 1
		}
		if closeErr != nil {
			fmt.Fprintf(stderr, "raftlog: %s: %v\n", name, closeErr)
			return 1
		}
	}
	return 0
}

func parseTopicSet(csv string) map[string]bool {
	if strings.TrimSpace(csv) == "" {
		return nil
	}
	set := make(map[string]bool)
	for _, part := range strings.Split(csv, ",") {
		t := strings.ToUpper(strings.TrimSpace(part))
		if t != "" {
			set[t] = true
		}
	}
	if len(set) == 0 {
		return nil
	}
	return set
}

func stream(r io.Reader, w io.Writer, fmtr *formatter) error {
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadString('\n')
		if len(line) > 0 {
			if out, ok := fmtr.formatLine(line); ok {
				if _, werr := io.WriteString(w, out+"\n"); werr != nil {
					return werr
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}
