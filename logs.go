package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	idleLimit = 5 * time.Minute
	// A rollout can contain large tool results and embedded images. Read
	// metadata and a bounded tail on startup, then only newly appended bytes.
	maxTail = 2 << 20
	maxHead = 256 << 10
)

type cursor struct {
	worker
	info         fs.FileInfo
	offset       int64
	haveMeta     bool
	historyStart uint64
}

func (c *cursor) refresh(path string, info fs.FileInfo) error {
	if c.info != nil && os.SameFile(info, c.info) {
		if info.Size() == c.info.Size() && info.ModTime().Equal(c.info.ModTime()) {
			return nil
		}
		if info.Size() <= c.info.Size() {
			*c = cursor{}
		}
	} else {
		*c = cursor{}
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	// A poll may have caught an empty file or partial header just before
	// Codex appended several megabytes of inherited history.
	if c.offset == 0 {
		c.ID, c.Project = strings.TrimSuffix(path, ".jsonl"), "codex"
		if info.Size() > maxTail {
			first, err := readAt(file, 0, maxHead)
			if err != nil {
				return err
			}
			line, _, _ := bytes.Cut(first, []byte{'\n'})
			c.consume(line, info.ModTime())
		}
	}

	start := max(c.offset, info.Size()-maxTail)
	data, err := readAt(file, start, info.Size()-start)
	if err != nil {
		return err
	}
	if start != c.offset {
		// The first bytes might be the end of an arbitrarily large record.
		_, data, _ = bytes.Cut(data, []byte{'\n'})
	}
	for len(data) > 0 {
		line, rest, complete := bytes.Cut(data, []byte{'\n'})
		if !complete && !json.Valid(line) {
			break // Partial write. Retry from here on the next change.
		}
		c.consume(line, info.ModTime())
		data = rest
	}
	c.offset = info.Size() - int64(len(data))
	c.info = info
	return nil
}

func readAt(f *os.File, offset, length int64) ([]byte, error) {
	data := make([]byte, length)
	_, err := f.ReadAt(data, offset)
	return data, err
}

type logReader struct {
	root   string
	files  map[string]cursor
	quiet  map[string]int64
	titles titleIndex
}

type snapshot struct {
	workers []worker
	notice  string
}

// On Windows, an open rollout can grow for hours without its modification
// time advancing. Probe a small tail once before treating it as historical.
// If the last record is too big or incomplete, let refresh handle it.
func quietTail(path string, size int64, now time.Time) (bool, error) {
	file, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer file.Close()
	length := min(size, 8<<10)
	data, err := readAt(file, size-length, length)
	if err != nil {
		return false, err
	}
	data = bytes.TrimSpace(data)
	last := data[bytes.LastIndexByte(data, '\n')+1:]
	var row struct {
		Timestamp time.Time `json:"timestamp"`
	}
	if json.Unmarshal(last, &row) != nil || row.Timestamp.IsZero() {
		return false, nil
	}
	return now.Sub(row.Timestamp) >= idleLimit, nil
}

func (r *logReader) scan(now time.Time) snapshot {
	var result snapshot
	recent := make(map[string]cursor)
	quiet := make(map[string]int64, len(r.quiet))
	byID := make(map[string]worker)
	// Continue tracking sizes in old date directories for resumed threads.
	err := filepath.WalkDir(r.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if path == r.root {
				return err
			}
			if !errors.Is(err, os.ErrNotExist) {
				result.notice = "some logs unreadable"
			}
			return nil
		}
		if path == r.root && !d.IsDir() {
			return errors.New("expected a sessions directory")
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".jsonl") || !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				result.notice = "some logs unreadable"
			}
			return nil
		}
		c, tracked := r.files[path]
		stale := now.Sub(info.ModTime()) >= idleLimit
		if stale && !tracked {
			size, seen := r.quiet[path]
			if !seen {
				cold, err := quietTail(path, info.Size(), now)
				if err != nil {
					if !errors.Is(err, os.ErrNotExist) {
						result.notice = "some logs unreadable"
					}
					return nil
				}
				if cold {
					quiet[path] = info.Size()
					return nil
				}
			} else if size == info.Size() {
				quiet[path] = size
				return nil
			}
		}
		if err := c.refresh(path, info); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, io.EOF) {
			result.notice = "some logs unreadable"
		}
		if stale && now.Sub(c.Updated) >= idleLimit && c.info != nil && c.info.Size() == info.Size() {
			quiet[path] = info.Size()
			return nil
		}
		recent[path] = c
		if !c.Updated.IsZero() && now.Sub(c.Updated) < idleLimit && c.Updated.After(byID[c.ID].Updated) {
			byID[c.ID] = c.worker
		}
		return nil
	})
	if errors.Is(err, os.ErrNotExist) {
		result.notice = "waiting for Codex logs"
	} else if err != nil {
		result.notice = "cannot read sessions"
	}
	r.files = recent
	r.quiet = quiet
	if len(byID) > 0 {
		r.titles.refresh(filepath.Join(r.root, "..", "session_index.jsonl"))
	}
	for _, w := range byID {
		// Titles can arrive or change independently of the rollout. A rename
		// shouldn't change the activity, seat or five-minute idle timer.
		if name := r.titles.names[w.ID]; name != "" {
			w.Title = name
		}
		result.workers = append(result.workers, w)
	}
	// Prefer working threads when assigning desks at startup or filling a
	// vacancy. Updates to a seated thread never change its seat.
	sort.Slice(result.workers, func(i, j int) bool {
		a, b := result.workers[i], result.workers[j]
		if a.Finished != b.Finished {
			return !a.Finished
		}
		if !a.Updated.Equal(b.Updated) {
			return a.Updated.After(b.Updated)
		}
		return a.ID < b.ID
	})
	return result
}
