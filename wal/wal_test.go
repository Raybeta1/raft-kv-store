package wal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func mustOpen(t *testing.T, dir string) (*Storage, HardState, *Snapshot, []Entry) {
	t.Helper()
	s, hs, snap, ents, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return s, hs, snap, ents
}

func ents(from, to, term uint64) []Entry {
	var out []Entry
	for i := from; i <= to; i++ {
		out = append(out, Entry{Index: i, Term: term, Data: []byte{byte(i)}})
	}
	return out
}

func TestRoundTrip(t *testing.T) {
	dir := t.TempDir()
	s, _, _, _ := mustOpen(t, dir)
	if err := s.SetHardState(HardState{Term: 3, VotedFor: 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ents(1, 10, 3)); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	s.Close()

	s, hs, snap, got := mustOpen(t, dir)
	defer s.Close()
	if hs.Term != 3 || hs.VotedFor != 2 {
		t.Fatalf("hard state = %+v", hs)
	}
	if snap != nil {
		t.Fatalf("unexpected snapshot")
	}
	if len(got) != 10 || got[9].Index != 10 || got[9].Data[0] != 10 {
		t.Fatalf("entries = %+v", got)
	}
}

func TestTruncationByOverwrite(t *testing.T) {
	dir := t.TempDir()
	s, _, _, _ := mustOpen(t, dir)
	s.Append(ents(1, 5, 1))
	// A new leader overwrites from index 3 with term 2.
	s.Append(ents(3, 4, 2))
	s.Sync()
	s.Close()

	s, _, _, got := mustOpen(t, dir)
	defer s.Close()
	if len(got) != 4 {
		t.Fatalf("want 4 entries, got %d", len(got))
	}
	if got[2].Term != 2 || got[3].Term != 2 || got[1].Term != 1 {
		t.Fatalf("bad terms: %+v", got)
	}
}

func TestTornTailIsTruncated(t *testing.T) {
	dir := t.TempDir()
	s, _, _, _ := mustOpen(t, dir)
	s.Append(ents(1, 3, 1))
	s.Sync()
	s.Close()

	// Simulate a crash in the middle of writing a 4th record.
	path := filepath.Join(dir, walFile)
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{40, 0, 0, 0, 1, 2, 3, 4, recEntry, 9})
	f.Close()

	s, _, _, got := mustOpen(t, dir)
	if len(got) != 3 {
		t.Fatalf("want 3 entries after torn tail, got %d", len(got))
	}
	// Appending after recovery must produce a readable log.
	s.Append(ents(4, 4, 1))
	s.Sync()
	s.Close()
	s, _, _, got = mustOpen(t, dir)
	defer s.Close()
	if len(got) != 4 {
		t.Fatalf("want 4 entries, got %d", len(got))
	}
}

func TestMidFileCorruptionDetected(t *testing.T) {
	dir := t.TempDir()
	s, _, _, _ := mustOpen(t, dir)
	s.Append(ents(1, 5, 1))
	s.Sync()
	s.Close()

	path := filepath.Join(dir, walFile)
	data, _ := os.ReadFile(path)
	data[headerSize+3] ^= 0xff // flip a byte inside the first record
	os.WriteFile(path, data, 0o644)

	_, _, _, _, err := Open(dir, Options{})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("want ErrCorrupt, got %v", err)
	}
}

func TestSnapshotCompaction(t *testing.T) {
	dir := t.TempDir()
	s, _, _, _ := mustOpen(t, dir)
	s.Append(ents(1, 100, 1))
	s.Sync()
	all := ents(1, 100, 1)
	if err := s.SaveSnapshot(Snapshot{Index: 90, Term: 1, Data: []byte("state")}, all[90:], HardState{Term: 1, VotedFor: 1}); err != nil {
		t.Fatal(err)
	}
	s.Append(ents(101, 105, 2))
	s.Sync()
	before, _ := os.Stat(filepath.Join(dir, walFile))
	s.Close()

	s, hs, snap, got := mustOpen(t, dir)
	defer s.Close()
	if snap == nil || snap.Index != 90 || string(snap.Data) != "state" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if hs.Term != 1 || hs.VotedFor != 1 {
		t.Fatalf("hs = %+v", hs)
	}
	if len(got) != 15 || got[0].Index != 91 || got[14].Index != 105 {
		t.Fatalf("entries: len=%d first=%d", len(got), got[0].Index)
	}
	if before.Size() > 15*(headerSize+18)+headerSize+17 {
		t.Fatalf("wal was not compacted: %d bytes", before.Size())
	}
}

func TestCorruptSnapshotDetected(t *testing.T) {
	dir := t.TempDir()
	s, _, _, _ := mustOpen(t, dir)
	s.SaveSnapshot(Snapshot{Index: 5, Term: 1, Data: []byte("hello")}, nil, HardState{Term: 1})
	s.Close()
	path := filepath.Join(dir, snapFile)
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 1
	os.WriteFile(path, data, 0o644)
	if _, _, _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("want ErrCorrupt, got %v", err)
	}
}
