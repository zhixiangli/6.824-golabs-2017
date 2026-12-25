// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

const maxPeerID = 1000

type logEntry struct {
	raw       string
	parsed    bool
	wallClock bool
	wall      time.Time
	rel       time.Duration
	topic     string
	peer      int
	message   string
}

func parseTimeUnit(s string) (time.Duration, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "ns":
		return time.Nanosecond, nil
	case "us", "µs":
		return time.Microsecond, nil
	case "100us":
		return 100 * time.Microsecond, nil
	case "ms":
		return time.Millisecond, nil
	case "s":
		return time.Second, nil
	default:
		return 0, fmt.Errorf("invalid -unit %q (want ns, us, 100us, ms, or s)", s)
	}
}

func parseLine(line string, unit time.Duration) logEntry {
	raw := strings.TrimRight(line, "\r\n")
	trimmed := strings.TrimLeft(raw, " \t")
	if trimmed == "" {
		return logEntry{raw: raw, peer: -1}
	}

	wallClock, wall, rel, rest, ok := parseTimestamp(trimmed, unit)
	if !ok {
		return logEntry{raw: raw, peer: -1}
	}

	tok1, after1 := nextToken(rest)
	if tok1 == "" {
		return logEntry{raw: raw, peer: -1}
	}

	e := logEntry{
		raw:       raw,
		wallClock: wallClock,
		wall:      wall,
		rel:       rel,
		peer:      -1,
	}

	hasMeta := false
	if peer, isPeer := parsePeer(tok1); isPeer {
		e.peer = peer
		hasMeta = true
		tok2, after2 := nextToken(after1)
		if topic, isTopic := parseTopic(tok2); isTopic {
			e.topic = topic
			e.message = strings.TrimLeft(after2, " \t")
		} else {
			e.message = strings.TrimLeft(after1, " \t")
		}
	} else if topic, isTopic := parseTopic(tok1); isTopic {
		e.topic = topic
		hasMeta = true
		tok2, after2 := nextToken(after1)
		if peer, isPeer := parsePeer(tok2); isPeer {
			e.peer = peer
			e.message = strings.TrimLeft(after2, " \t")
		} else {
			e.message = strings.TrimLeft(after1, " \t")
		}
	}

	if !hasMeta {
		return logEntry{raw: raw, peer: -1}
	}
	e.parsed = true
	return e
}

func nextToken(s string) (tok, rest string) {
	s = strings.TrimLeft(s, " \t")
	if s == "" {
		return "", ""
	}
	i := strings.IndexAny(s, " \t")
	if i < 0 {
		return s, ""
	}
	return s[:i], s[i:]
}

func parseTimestamp(s string, unit time.Duration) (wallClock bool, wall time.Time, rel time.Duration, rest string, ok bool) {
	tok1, after1 := nextToken(s)
	if tok1 == "" {
		return false, time.Time{}, 0, s, false
	}

	// Go standard log format: YYYY/MM/DD HH:MM:SS[.frac]
	if len(tok1) == 10 && tok1[4] == '/' && tok1[7] == '/' {
		tok2, after2 := nextToken(after1)
		if tok2 != "" {
			if t, err := time.Parse("2006/01/02 15:04:05.999999999", tok1+" "+tok2); err == nil {
				return true, t, 0, after2, true
			}
		}
	}

	// RFC3339 / RFC3339Nano
	if strings.ContainsRune(tok1, 'T') {
		if t, err := time.Parse(time.RFC3339Nano, tok1); err == nil {
			return true, t, 0, after1, true
		}
	}

	// Time-only: HH:MM:SS[.frac]
	if len(tok1) >= 8 && tok1[2] == ':' && tok1[5] == ':' {
		if t, err := time.Parse("15:04:05.999999999", tok1); err == nil {
			return true, t, 0, after1, true
		}
	}

	// Plain non-negative integer or decimal (scaled by unit).
	if isPlainNumber(tok1) {
		val, err := strconv.ParseFloat(tok1, 64)
		if err == nil && !math.IsNaN(val) && !math.IsInf(val, 0) {
			ns := math.Round(val * float64(unit))
			if ns >= 0 && ns <= float64(math.MaxInt64/2) {
				return false, time.Time{}, time.Duration(ns), after1, true
			}
		}
	}

	// Go duration token (e.g. 421ms, 1.5s, 250us).
	if tok1[0] >= '0' && tok1[0] <= '9' {
		if d, err := time.ParseDuration(tok1); err == nil {
			return false, time.Time{}, d, after1, true
		}
	}

	return false, time.Time{}, 0, s, false
}

func isPlainNumber(s string) bool {
	if s == "" {
		return false
	}
	dots := 0
	digits := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			digits++
		} else if c == '.' {
			dots++
			if dots > 1 {
				return false
			}
		} else {
			return false
		}
	}
	return digits > 0
}

func parsePeer(tok string) (int, bool) {
	if tok == "" {
		return -1, false
	}
	if len(tok) >= 2 && tok[0] == '[' && tok[len(tok)-1] == ']' {
		tok = tok[1 : len(tok)-1]
	}
	var digits string
	switch {
	case len(tok) >= 2 && (tok[0] == 'S' || tok[0] == 's') && isAllDigits(tok[1:]):
		digits = tok[1:]
	case len(tok) >= 6 && strings.EqualFold(tok[:5], "peer=") && isAllDigits(tok[5:]):
		digits = tok[5:]
	default:
		return -1, false
	}
	id, err := strconv.Atoi(digits)
	if err != nil || id < 0 || id > maxPeerID {
		return -1, false
	}
	return id, true
}

func parseTopic(tok string) (string, bool) {
	if tok == "" {
		return "", false
	}
	bracketed := false
	if len(tok) >= 3 && tok[0] == '[' && tok[len(tok)-1] == ']' {
		tok = tok[1 : len(tok)-1]
		bracketed = true
	}
	if len(tok) == 0 || len(tok) > 16 {
		return "", false
	}
	if !bracketed && len(tok) < 2 {
		return "", false
	}
	letters := 0
	for i := 0; i < len(tok); i++ {
		c := tok[i]
		isUpper := c >= 'A' && c <= 'Z'
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if bracketed && !(isUpper || isLower) {
				return "", false
			}
			if !bracketed && !isUpper {
				return "", false
			}
		} else {
			if bracketed && !(isUpper || isLower || isDigit || c == '_' || c == '-') {
				return "", false
			}
			if !bracketed && !(isUpper || isDigit || c == '_' || c == '-') {
				return "", false
			}
		}
		if isUpper || isLower {
			letters++
		}
	}
	// Require at least two letters for bare topics so tokens like T1 (term)
	// or C0 (client) are not mistaken for topics.
	if !bracketed && letters < 2 {
		return "", false
	}
	return strings.ToUpper(tok), true
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
