package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeLog(t *testing.T, path string, at time.Time, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteString(content); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

func record(t time.Time, kind string) string {
	return fmt.Sprintf(`{"timestamp":"%s","type":"event_msg","payload":{"type":"%s"}}`+"\n", t.Format(time.RFC3339Nano), kind)
}

const meta = `{"type":"session_meta","payload":{"id":"abc","cwd":"/projects/workertop"}}` + "\n"

func TestLogLifecycle(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	reader := logReader{root: filepath.Join(t.TempDir(), "sessions")}
	path := filepath.Join(reader.root, "2024", "03", "20", "rollout-abc.jsonl")
	if s := reader.scan(now); len(s.workers) > 0 || s.notice == "" {
		t.Fatalf("missing root: %+v", s)
	}
	writeLog(t, path, now, meta+record(now, "task_started"))
	check := func(at time.Time, want string) {
		t.Helper()
		s := reader.scan(at)
		if s.notice != "" || len(s.workers) != 1 {
			t.Fatalf("snapshot at %s: %+v", at, s)
		}
		w := s.workers[0]
		if w.ID != "abc" || w.Project != "workertop" || w.Activity != want {
			t.Fatalf("got %+v, want activity %q", w, want)
		}
	}
	check(now, "thinking")
	offset := reader.files[path].offset
	finish := now.Add(4 * time.Minute)
	event := record(finish, "task_complete")
	writeLog(t, path, finish, event[:30])
	check(finish, "thinking")
	if got := reader.files[path].offset; got != offset {
		t.Fatalf("partial line consumed at %d, want %d", got, offset)
	}
	writeLog(t, path, finish, event[30:])
	check(finish, "finish")
	if reader.files[path].offset != offset+int64(len(event)) {
		t.Fatal("reader didn't advance")
	}
	check(finish.Add(idleLimit-time.Nanosecond), "finish")
	if s := reader.scan(finish.Add(idleLimit)); len(s.workers) != 0 {
		t.Fatalf("worker stayed past 5 min: %+v", s)
	}
	later := finish.Add(24 * time.Hour)
	writeLog(t, path, later, record(later, "task_started"))
	check(later, "thinking")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if s := reader.scan(later); len(s.workers) != 0 || len(reader.files) != 0 {
		t.Fatalf("deleted session stuck in cache: %+v", s)
	}
}

func TestIgnoreStaleAndDuplicateSessions(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	r := logReader{root: t.TempDir()}
	write := func(file string, at time.Time, data string) { writeLog(t, filepath.Join(r.root, file), at, data) }
	write("other.jsonl", now, meta+record(now.Add(-time.Minute), "task_complete"))
	write("new.jsonl", now, meta+record(now, "task_started"))
	write("stale.jsonl", now, record(now.Add(-time.Hour), "task_started"))
	write("history.jsonl", now.Add(-time.Hour), record(now.Add(-time.Hour), "task_started"))
	write("not-a-log.txt", now, record(now, "task_started"))
	if s := r.scan(now); len(s.workers) != 1 || s.workers[0].ID != "abc" || s.workers[0].Finished {
		t.Fatalf("unexpected snapshot: %+v", s)
	}
	if len(r.files) != 3 {
		t.Fatalf("historical/non-rollout file kept active: %v", r.files)
	}
	if len(r.quiet) != 1 {
		t.Fatalf("expected one quiet log, got %d", len(r.quiet))
	}
}

func TestLargeSessionAndTruncation(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	r := logReader{root: t.TempDir()}
	file := filepath.Join(r.root, "large.jsonl")
	junk := strings.Repeat("x", maxTail+100)
	writeLog(t, file, now, meta+junk+"\nmalformed\n"+strings.TrimSpace(record(now, "task_complete")))
	if s := r.scan(now); len(s.workers) != 1 || s.workers[0].ID != "abc" || !s.workers[0].Finished {
		t.Fatalf("tail scan lost metadata or last event: %+v", s)
	}
	if err := os.Truncate(file, 0); err != nil {
		t.Fatal(err)
	}
	writeLog(t, file, now, record(now, "task_started"))
	if s := r.scan(now); len(s.workers) != 1 || s.workers[0].ID == "abc" || s.workers[0].Finished {
		t.Fatalf("truncated file reused stale state: %+v", s)
	}
	writeLog(t, file, now, junk+"\n"+record(now, "task_complete"))
	if s := r.scan(now); len(s.workers) != 1 || !s.workers[0].Finished {
		t.Fatalf("did not recover from oversized append: %+v", s)
	}
}

func TestActiveRolloutWithStaleFileTime(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-8 * time.Hour)
	r := logReader{root: t.TempDir()}
	file := filepath.Join(r.root, "rollout-abc.jsonl")
	writeLog(t, file, old, meta+record(now, "task_started"))
	check := func(at time.Time, want string) {
		t.Helper()
		s := r.scan(at)
		if want == "" && len(s.workers) == 0 {
			return
		}
		if len(s.workers) != 1 || s.workers[0].ID != "abc" || s.workers[0].Activity != want {
			t.Fatalf("want %q, got %+v", want, s)
		}
	}
	check(now, "thinking")
	check(now.Add(time.Second), "thinking")
	check(now.Add(idleLimit), "")
	later := now.Add(2 * idleLimit)
	writeLog(t, file, old, record(later, "user_message"))
	check(later, "reading task")
	writeLog(t, file, old, record(later, "task_complete"))
	check(later, "finish")
	check(later.Add(idleLimit), "")
}

func TestStaleFileTimeWithLargeLastRecord(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	r := logReader{root: t.TempDir()}
	file := filepath.Join(r.root, "rollout-abc.jsonl")
	large := strings.Replace(record(now, "task_started"), "}}", `,"extra":"`+strings.Repeat("x", 16<<10)+`"}}`, 1)
	writeLog(t, file, now.Add(-time.Hour), meta+large)
	if s := r.scan(now); len(s.workers) != 1 || s.workers[0].Activity != "thinking" {
		t.Fatalf("large final event lost: %+v", s)
	}
}
