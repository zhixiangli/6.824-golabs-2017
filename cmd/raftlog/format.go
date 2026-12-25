// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"math"
	"strings"
	"time"
)

const ansiReset = "\x1b[0m"

var topicColors = map[string]string{
	"TIMR": "\x1b[90m",   // bright black / gray
	"TRCE": "\x1b[90m",   // bright black / gray
	"VOTE": "\x1b[33m",   // yellow
	"TERM": "\x1b[32m",   // green
	"LEAD": "\x1b[1;35m", // bold magenta
	"LOG1": "\x1b[34m",   // blue
	"LOG2": "\x1b[36m",   // cyan
	"CMIT": "\x1b[1;32m", // bold green
	"APPL": "\x1b[92m",   // bright green
	"SNAP": "\x1b[96m",   // bright cyan
	"PERS": "\x1b[37m",   // white
	"CLNT": "\x1b[35m",   // magenta
	"DROP": "\x1b[31m",   // red
	"WARN": "\x1b[93m",   // bright yellow
	"EROR": "\x1b[1;31m", // bold red
	"ERR":  "\x1b[1;31m", // bold red
	"INFO": "\x1b[94m",   // bright blue
	"TEST": "\x1b[1;36m", // bold cyan
}

var fallbackPalette = []string{
	"\x1b[32m",
	"\x1b[33m",
	"\x1b[34m",
	"\x1b[35m",
	"\x1b[36m",
	"\x1b[94m",
}

type formatOptions struct {
	peers    int
	colWidth int
	color    bool
	header   bool
	include  map[string]bool
	exclude  map[string]bool
	unit     time.Duration
}

type formatter struct {
	opts          formatOptions
	hasPrev       bool
	prevWallClock bool
	prevWall      time.Time
	prevRel       time.Duration
	headerPrinted bool
}

func newFormatter(opts formatOptions) *formatter {
	return &formatter{opts: opts}
}

func (f *formatter) shouldEmit(e logEntry) bool {
	if !e.parsed {
		return true
	}
	if len(f.opts.include) > 0 && !f.opts.include[e.topic] {
		return false
	}
	if f.opts.exclude[e.topic] {
		return false
	}
	return true
}

func (f *formatter) formatLine(line string) (string, bool) {
	e := parseLine(line, f.opts.unit)
	if !e.parsed {
		return e.raw, true
	}
	if !f.shouldEmit(e) {
		return "", false
	}

	var delta time.Duration
	if f.hasPrev && f.prevWallClock == e.wallClock {
		if e.wallClock {
			delta = e.wall.Sub(f.prevWall)
		} else {
			delta = e.rel - f.prevRel
		}
	}
	f.hasPrev = true
	f.prevWallClock = e.wallClock
	f.prevWall = e.wall
	f.prevRel = e.rel

	var b strings.Builder
	if f.opts.header && !f.headerPrinted {
		f.headerPrinted = true
		b.WriteString(f.formatHeader(e.wallClock))
		b.WriteByte('\n')
	}

	b.WriteString(formatTimestamp(e))
	b.WriteByte(' ')
	fmt.Fprintf(&b, "%8s", formatDelta(delta))
	b.WriteByte(' ')

	if e.peer > 0 && f.opts.colWidth > 0 {
		b.WriteString(strings.Repeat(" ", e.peer*f.opts.colWidth))
	}

	payload := formatPayload(e)
	if f.opts.color {
		b.WriteString(colorForTopic(e.topic))
		b.WriteString(payload)
		b.WriteString(ansiReset)
	} else {
		b.WriteString(payload)
	}
	return b.String(), true
}

func (f *formatter) formatHeader(wallClock bool) string {
	var b strings.Builder
	if wallClock {
		fmt.Fprintf(&b, "%-15s %8s ", "TIME", "DELTA")
	} else {
		fmt.Fprintf(&b, "%-10s %8s ", "TIME", "DELTA")
	}
	for i := 0; i < f.opts.peers; i++ {
		label := fmt.Sprintf("S%d", i)
		if i == f.opts.peers-1 || f.opts.colWidth == 0 {
			b.WriteString(label)
			if i < f.opts.peers-1 {
				b.WriteByte(' ')
			}
		} else if len(label) < f.opts.colWidth {
			b.WriteString(label)
			b.WriteString(strings.Repeat(" ", f.opts.colWidth-len(label)))
		} else {
			b.WriteString(label)
			b.WriteByte(' ')
		}
	}
	return b.String()
}

func formatTimestamp(e logEntry) string {
	if e.wallClock {
		return e.wall.Format("15:04:05.000000")
	}
	return fmt.Sprintf("%8.1fms", float64(e.rel)/float64(time.Millisecond))
}

func formatDelta(d time.Duration) string {
	if d == 0 {
		return "+0ms"
	}
	sign := "+"
	abs := d
	if d < 0 {
		sign = "-"
		if d == math.MinInt64 {
			abs = math.MaxInt64
		} else {
			abs = -d
		}
	}
	switch {
	case abs < time.Microsecond:
		return fmt.Sprintf("%s%dns", sign, abs)
	case abs < time.Millisecond:
		return fmt.Sprintf("%s%dus", sign, abs/time.Microsecond)
	case abs < time.Second:
		if abs%time.Millisecond == 0 {
			return fmt.Sprintf("%s%dms", sign, abs/time.Millisecond)
		}
		return fmt.Sprintf("%s%.1fms", sign, float64(abs)/float64(time.Millisecond))
	default:
		return fmt.Sprintf("%s%.2fs", sign, float64(abs)/float64(time.Second))
	}
}

func formatPayload(e logEntry) string {
	parts := make([]string, 0, 3)
	if e.topic != "" {
		parts = append(parts, e.topic)
	}
	if e.peer >= 0 {
		parts = append(parts, fmt.Sprintf("S%d", e.peer))
	}
	if e.message != "" {
		parts = append(parts, e.message)
	}
	return strings.Join(parts, " ")
}

func colorForTopic(topic string) string {
	if c, ok := topicColors[topic]; ok {
		return c
	}
	if topic == "" {
		return "\x1b[37m"
	}
	var h uint32
	for i := 0; i < len(topic); i++ {
		h = h*31 + uint32(topic[i])
	}
	return fallbackPalette[int(h)%len(fallbackPalette)]
}
