// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseLine(t *testing.T) {
	tests := []struct {
		name      string
		line      string
		unit      time.Duration
		parsed    bool
		wallClock bool
		wantRel   time.Duration
		wantWall  string
		wantTopic string
		wantPeer  int
		wantMsg   string
	}{
		{
			name:      "numeric ms topic then peer",
			line:      "000421 VOTE S1 T2 granted vote to S0\n",
			unit:      time.Millisecond,
			parsed:    true,
			wantRel:   421 * time.Millisecond,
			wantTopic: "VOTE",
			wantPeer:  1,
			wantMsg:   "T2 granted vote to S0",
		},
		{
			name:      "numeric 100us unit",
			line:      "000421 LOG1 S0 T1 appended 2 entries",
			unit:      100 * time.Microsecond,
			parsed:    true,
			wantRel:   42100 * time.Microsecond,
			wantTopic: "LOG1",
			wantPeer:  0,
			wantMsg:   "T1 appended 2 entries",
		},
		{
			name:      "numeric fractional ms",
			line:      "12.5 CMIT S2 index=4",
			unit:      time.Millisecond,
			parsed:    true,
			wantRel:   12500 * time.Microsecond,
			wantTopic: "CMIT",
			wantPeer:  2,
			wantMsg:   "index=4",
		},
		{
			name:      "go log standard timestamp with microseconds",
			line:      "2026/03/01 10:00:00.123456 LEAD S3 T4 became leader\r\n",
			unit:      time.Millisecond,
			parsed:    true,
			wallClock: true,
			wantWall:  "10:00:00.123456",
			wantTopic: "LEAD",
			wantPeer:  3,
			wantMsg:   "T4 became leader",
		},
		{
			name:      "go log time-only without fraction",
			line:      "10:00:05 SNAP S0 lastIncluded=50",
			unit:      time.Millisecond,
			parsed:    true,
			wallClock: true,
			wantWall:  "10:00:05.000000",
			wantTopic: "SNAP",
			wantPeer:  0,
			wantMsg:   "lastIncluded=50",
		},
		{
			name:      "rfc3339nano timestamp",
			line:      "2026-03-01T10:00:00.250000Z TERM S1 updated to 3",
			unit:      time.Millisecond,
			parsed:    true,
			wallClock: true,
			wantWall:  "10:00:00.250000",
			wantTopic: "TERM",
			wantPeer:  1,
			wantMsg:   "updated to 3",
		},
		{
			name:      "go duration timestamp",
			line:      "1.5s PERS S2 saved term=3",
			unit:      time.Millisecond,
			parsed:    true,
			wantRel:   1500 * time.Millisecond,
			wantTopic: "PERS",
			wantPeer:  2,
			wantMsg:   "saved term=3",
		},
		{
			name:      "peer before topic",
			line:      "100 S2 VOTE T1 request from S0",
			unit:      time.Millisecond,
			parsed:    true,
			wantRel:   100 * time.Millisecond,
			wantTopic: "VOTE",
			wantPeer:  2,
			wantMsg:   "T1 request from S0",
		},
		{
			name:      "bracketed lowercase topic and peer",
			line:      "200 [vote] [s4] granted",
			unit:      time.Millisecond,
			parsed:    true,
			wantRel:   200 * time.Millisecond,
			wantTopic: "VOTE",
			wantPeer:  4,
			wantMsg:   "granted",
		},
		{
			name:      "key value peer token",
			line:      "200 KV peer=2 Put k=v",
			unit:      time.Millisecond,
			parsed:    true,
			wantRel:   200 * time.Millisecond,
			wantTopic: "KV",
			wantPeer:  2,
			wantMsg:   "Put k=v",
		},
		{
			name:      "peer only does not swallow term token as topic",
			line:      "100 S1 T2 heartbeat received",
			unit:      time.Millisecond,
			parsed:    true,
			wantRel:   100 * time.Millisecond,
			wantTopic: "",
			wantPeer:  1,
			wantMsg:   "T2 heartbeat received",
		},
		{
			name:      "topic without peer",
			line:      "000050 INFO TEST starting TestBasicAgree3B",
			unit:      time.Millisecond,
			parsed:    true,
			wantRel:   50 * time.Millisecond,
			wantTopic: "INFO",
			wantPeer:  -1,
			wantMsg:   "TEST starting TestBasicAgree3B",
		},
		{
			name:   "unparsed go test banner",
			line:   "=== RUN   TestBasicAgree3B",
			unit:   time.Millisecond,
			parsed: false,
		},
		{
			name:   "unparsed bare number line",
			line:   "42 entries committed",
			unit:   time.Millisecond,
			parsed: false,
		},
		{
			name:      "unparsed negative peer ignored",
			line:      "100 VOTE S-1 bad",
			unit:      time.Millisecond,
			parsed:    true,
			wantRel:   100 * time.Millisecond,
			wantTopic: "VOTE",
			wantPeer:  -1,
			wantMsg:   "S-1 bad",
		},
		{
			name:   "blank line",
			line:   "   \n",
			unit:   time.Millisecond,
			parsed: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := parseLine(tc.line, tc.unit)
			if got.parsed != tc.parsed {
				t.Fatalf("parsed = %v, want %v (entry=%+v)", got.parsed, tc.parsed, got)
			}
			if !tc.parsed {
				return
			}
			if got.wallClock != tc.wallClock {
				t.Fatalf("wallClock = %v, want %v", got.wallClock, tc.wallClock)
			}
			if tc.wallClock {
				if gotWall := got.wall.Format("15:04:05.000000"); gotWall != tc.wantWall {
					t.Errorf("wall = %q, want %q", gotWall, tc.wantWall)
				}
			} else if got.rel != tc.wantRel {
				t.Errorf("rel = %v, want %v", got.rel, tc.wantRel)
			}
			if got.topic != tc.wantTopic {
				t.Errorf("topic = %q, want %q", got.topic, tc.wantTopic)
			}
			if got.peer != tc.wantPeer {
				t.Errorf("peer = %d, want %d", got.peer, tc.wantPeer)
			}
			if got.message != tc.wantMsg {
				t.Errorf("message = %q, want %q", got.message, tc.wantMsg)
			}
		})
	}
}

func TestFormatColumnsAndDeltas(t *testing.T) {
	input := strings.Join([]string{
		"=== RUN   TestInitialElection3A",
		"10 VOTE S0 T1 start",
		"12.5 VOTE S1 T1 grant",
		"12 VOTE S2 T1 out-of-order",
		"1512 LEAD S0 T1 won",
		"--- PASS: TestInitialElection3A (1.51s)",
	}, "\n") + "\n"

	var stdout, stderr bytes.Buffer
	code := run([]string{"-color=never", "-col-width=10"}, strings.NewReader(input), &stdout, &stderr, false)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr = %q", code, stderr.String())
	}

	want := strings.Join([]string{
		"=== RUN   TestInitialElection3A",
		"    10.0ms     +0ms VOTE S0 T1 start",
		"    12.5ms   +2.5ms           VOTE S1 T1 grant",
		"    12.0ms   -500us                     VOTE S2 T1 out-of-order",
		"  1512.0ms   +1.50s LEAD S0 T1 won",
		"--- PASS: TestInitialElection3A (1.51s)",
	}, "\n") + "\n"

	if stdout.String() != want {
		t.Fatalf("stdout mismatch:\ngot:\n%s\nwant:\n%s", stdout.String(), want)
	}
}

func TestTopicFilteringUpdatesDeltaAgainstEmittedLines(t *testing.T) {
	input := strings.Join([]string{
		"100 VOTE S0 start",
		"150 TIMR S1 tick",
		"200 LOG1 S0 append",
		"450 LEAD S0 won",
	}, "\n")

	var stdout, stderr bytes.Buffer
	code := run([]string{"-color=never", "-col-width=0", "-topics=vote,lead,timr", "-ignore=TIMR"}, strings.NewReader(input), &stdout, &stderr, false)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr = %q", code, stderr.String())
	}

	want := strings.Join([]string{
		"   100.0ms     +0ms VOTE S0 start",
		"   450.0ms   +350ms LEAD S0 won",
	}, "\n") + "\n"

	if stdout.String() != want {
		t.Fatalf("stdout mismatch:\ngot:\n%s\nwant:\n%s", stdout.String(), want)
	}
}

func TestColorModes(t *testing.T) {
	input := "10 VOTE S0 start\n"

	t.Run("always emits ANSI", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if code := run([]string{"-color=always"}, strings.NewReader(input), &out, &errBuf, false); code != 0 {
			t.Fatalf("exit = %d, err = %s", code, errBuf.String())
		}
		if !strings.Contains(out.String(), "\x1b[") || !strings.Contains(out.String(), "\x1b[0m") {
			t.Fatalf("expected ANSI escape sequences, got %q", out.String())
		}
	})

	t.Run("auto emits ANSI on TTY without NO_COLOR", func(t *testing.T) {
		t.Setenv("NO_COLOR", "")
		var out, errBuf bytes.Buffer
		if code := run([]string{"-color=auto"}, strings.NewReader(input), &out, &errBuf, true); code != 0 {
			t.Fatalf("exit = %d, err = %s", code, errBuf.String())
		}
		if !strings.Contains(out.String(), "\x1b[") {
			t.Fatalf("expected ANSI on TTY, got %q", out.String())
		}
	})

	t.Run("auto suppresses ANSI when NO_COLOR is set", func(t *testing.T) {
		t.Setenv("NO_COLOR", "1")
		var out, errBuf bytes.Buffer
		if code := run([]string{"-color=auto"}, strings.NewReader(input), &out, &errBuf, true); code != 0 {
			t.Fatalf("exit = %d, err = %s", code, errBuf.String())
		}
		if strings.Contains(out.String(), "\x1b[") {
			t.Fatalf("expected NO_COLOR to suppress ANSI, got %q", out.String())
		}
	})

	t.Run("auto suppresses ANSI on non-TTY", func(t *testing.T) {
		t.Setenv("NO_COLOR", "")
		var out, errBuf bytes.Buffer
		if code := run([]string{"-color=auto"}, strings.NewReader(input), &out, &errBuf, false); code != 0 {
			t.Fatalf("exit = %d, err = %s", code, errBuf.String())
		}
		if strings.Contains(out.String(), "\x1b[") {
			t.Fatalf("expected no ANSI on non-TTY, got %q", out.String())
		}
	})
}

func TestHeaderAlignmentWallClockAndRelative(t *testing.T) {
	var out, errBuf bytes.Buffer
	input := "2026/03/01 10:00:00.000000 VOTE S1 hi\n"
	if code := run([]string{"-color=never", "-header", "-peers=3", "-col-width=8"}, strings.NewReader(input), &out, &errBuf, false); code != 0 {
		t.Fatalf("exit = %d, err = %s", code, errBuf.String())
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 lines, got %d: %q", len(lines), out.String())
	}
	s1Header := strings.Index(lines[0], "S1")
	s1Event := strings.Index(lines[1], "VOTE")
	if s1Header < 0 || s1Header != s1Event {
		t.Fatalf("header S1 at %d does not align with event VOTE at %d:\n%s\n%s", s1Header, s1Event, lines[0], lines[1])
	}
}

func TestStreamsLongLinesWithoutTruncation(t *testing.T) {
	longPayload := strings.Repeat("x", 100*1024)
	input := "10 LOG1 S0 " + longPayload
	var out, errBuf bytes.Buffer
	if code := run([]string{"-color=never"}, strings.NewReader(input), &out, &errBuf, false); code != 0 {
		t.Fatalf("exit = %d, err = %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), longPayload) {
		t.Fatalf("long payload was truncated; output len = %d", out.Len())
	}
}

func TestReadsFileArgumentsAndErrors(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "raft.log")
	if err := os.WriteFile(p, []byte("5 VOTE S0 from-file\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	if code := run([]string{"-color=never", p}, strings.NewReader(""), &out, &errBuf, false); code != 0 {
		t.Fatalf("exit = %d, err = %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "from-file") {
		t.Fatalf("missing file line in %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if code := run([]string{filepath.Join(dir, "missing.log")}, strings.NewReader(""), &out, &errBuf, false); code != 1 {
		t.Fatalf("expected exit 1 for missing file, got %d", code)
	}
	if errBuf.Len() == 0 {
		t.Fatalf("expected error message on stderr")
	}
}

func TestInvalidFlagsReturnExit2(t *testing.T) {
	cases := [][]string{
		{"-color=rainbow"},
		{"-unit=fortnight"},
		{"-col-width=-1"},
		{"-peers=0"},
		{"-unknown-flag"},
	}
	for _, args := range cases {
		var out, errBuf bytes.Buffer
		if code := run(args, strings.NewReader(""), &out, &errBuf, false); code != 2 {
			t.Errorf("args %v: exit = %d, want 2 (stderr=%q)", args, code, errBuf.String())
		}
	}
}

func TestHelpDashStdinAndEdgeCases(t *testing.T) {
	t.Run("help exits zero", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if code := run([]string{"-h"}, strings.NewReader(""), &out, &errBuf, false); code != 0 {
			t.Fatalf("exit = %d, want 0", code)
		}
		if !strings.Contains(errBuf.String(), "Usage: raftlog") {
			t.Fatalf("expected usage text, got %q", errBuf.String())
		}
	})

	t.Run("dash reads stdin and relative header aligns", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		input := "10 VOTE S2 hi\n"
		if code := run([]string{"-color=never", "-header", "-peers=3", "-col-width=6", "-"}, strings.NewReader(input), &out, &errBuf, false); code != 0 {
			t.Fatalf("exit = %d, err = %s", code, errBuf.String())
		}
		lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
		if len(lines) != 2 {
			t.Fatalf("expected 2 lines, got %d: %q", len(lines), out.String())
		}
		if strings.Index(lines[0], "S2") != strings.Index(lines[1], "VOTE") {
			t.Fatalf("header S2 misaligned with event:\n%s\n%s", lines[0], lines[1])
		}
	})

	t.Run("huge peer id is ignored as peer token", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if code := run([]string{"-color=never", "-col-width=10"}, strings.NewReader("10 VOTE S999999 huge\n"), &out, &errBuf, false); code != 0 {
			t.Fatalf("exit = %d, err = %s", code, errBuf.String())
		}
		want := "    10.0ms     +0ms VOTE S999999 huge\n"
		if out.String() != want {
			t.Fatalf("got %q, want %q", out.String(), want)
		}
	})

	t.Run("switching between relative and wall clock resets delta", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		input := "10 VOTE S0 rel\n10:00:00.500000 VOTE S0 wall\n"
		if code := run([]string{"-color=never", "-col-width=0"}, strings.NewReader(input), &out, &errBuf, false); code != 0 {
			t.Fatalf("exit = %d, err = %s", code, errBuf.String())
		}
		lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
		if len(lines) != 2 || !strings.Contains(lines[1], "+0ms") {
			t.Fatalf("expected delta reset on clock-kind switch, got %q", out.String())
		}
	})

	t.Run("peer index beyond -peers still indents cleanly", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if code := run([]string{"-color=never", "-peers=2", "-col-width=5"}, strings.NewReader("10 VOTE S3 extra\n"), &out, &errBuf, false); code != 0 {
			t.Fatalf("exit = %d, err = %s", code, errBuf.String())
		}
		want := "    10.0ms     +0ms                VOTE S3 extra\n"
		if out.String() != want {
			t.Fatalf("got %q, want %q", out.String(), want)
		}
	})

	t.Run("unknown topic receives deterministic ANSI color", func(t *testing.T) {
		c1 := colorForTopic("SHARD")
		c2 := colorForTopic("SHARD")
		if c1 == "" || c1 != c2 {
			t.Fatalf("expected stable ANSI color, got %q and %q", c1, c2)
		}
	})
}
