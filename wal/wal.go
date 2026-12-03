// Package wal implements durable storage for a Raft node: a CRC-checked,
// append-only write-ahead log for hard state and log entries, plus an
// atomically replaced snapshot file. Compaction rewrites the WAL so it only
// holds entries newer than the latest snapshot.
//
// WAL record layout (little endian):
//
//	+---------+---------+------+-----------+
//	| len u32 | crc u32 | type | payload   |
//	+---------+---------+------+-----------+
//
// len covers type+payload; crc is CRC-32C over type+payload. An incomplete or
// CRC-failing record at the very end of the file is treated as a torn write
// from a crash and truncated away. A CRC failure anywhere else is reported as
// corruption.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	walFile      = "wal"
	snapFile     = "snapshot"
	recHardState = byte(1)
	recEntry     = byte(2)
	headerSize   = 8
	snapMagic    = uint32(0x534e4150) // "SNAP"
	maxRecord    = 64 << 20
)

var (
	// ErrCorrupt is returned when a record in the middle of the WAL (or the
	// snapshot) fails its checksum.
	ErrCorrupt = errors.New("wal: corrupt record")
	crcTable   = crc32.MakeTable(crc32.Castagnoli)
)

// HardState is the Raft state that must be persisted before replying to RPCs.
type HardState struct {
	Term     uint64
	VotedFor int64
}

// Entry is a single Raft log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Snapshot is a point-in-time image of the state machine.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Options tune the storage.
type Options struct {
	// NoSync skips fsync. Only for tests and benchmarks that do not care
	// about crash durability of the host.
	NoSync bool
}

// Storage is a WAL plus snapshot living in one directory.
type Storage struct {
	dir  string
	opts Options

	mu      sync.Mutex
	cond    *sync.Cond
	f       *os.File
	w       *bufio.Writer
	syncing int
	closed  bool
}

// Open opens (or creates) storage in dir and returns its recovered contents.
func Open(dir string, opts Options) (*Storage, HardState, *Snapshot, []Entry, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, HardState{}, nil, nil, err
	}
	s := &Storage{dir: dir, opts: opts}
	s.cond = sync.NewCond(&s.mu)

	snap, err := readSnapshot(filepath.Join(dir, snapFile))
	if err != nil {
		return nil, HardState{}, nil, nil, err
	}
	var snapIndex uint64
	if snap != nil {
		snapIndex = snap.Index
	}

	hs, entries, goodLen, err := replay(filepath.Join(dir, walFile), snapIndex)
	if err != nil {
		return nil, HardState{}, nil, nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, walFile), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, HardState{}, nil, nil, err
	}
	// Drop a torn tail so new records start on a clean boundary.
	if err := f.Truncate(goodLen); err != nil {
		f.Close()
		return nil, HardState{}, nil, nil, err
	}
	if _, err := f.Seek(goodLen, io.SeekStart); err != nil {
		f.Close()
		return nil, HardState{}, nil, nil, err
	}
	s.f = f
	s.w = bufio.NewWriterSize(f, 256<<10)
	return s, hs, snap, entries, nil
}

// replay reads the WAL and returns the last hard state, the entries after
// snapIndex, and the length of the valid prefix of the file.
func replay(path string, snapIndex uint64) (HardState, []Entry, int64, error) {
	var hs HardState
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return hs, nil, 0, nil
	}
	if err != nil {
		return hs, nil, 0, err
	}
	var entries []Entry
	var off int64
	size := int64(len(data))
	for off < size {
		if size-off < headerSize {
			break // torn header at tail
		}
		n := int64(binary.LittleEndian.Uint32(data[off:]))
		sum := binary.LittleEndian.Uint32(data[off+4:])
		if off+headerSize+n > size {
			break // record runs past EOF: torn write at tail
		}
		if n == 0 || n > maxRecord {
			if n == 0 && allZero(data[off:]) {
				break // zero-filled tail (preallocated / torn)
			}
			return hs, nil, 0, fmt.Errorf("%w: bad length at offset %d", ErrCorrupt, off)
		}
		body := data[off+headerSize : off+headerSize+n]
		if crc32.Checksum(body, crcTable) != sum {
			if off+headerSize+n == size {
				break // last record half-written
			}
			return hs, nil, 0, fmt.Errorf("%w at offset %d", ErrCorrupt, off)
		}
		switch body[0] {
		case recHardState:
			if len(body) != 17 {
				return hs, nil, 0, fmt.Errorf("%w: bad hard state at %d", ErrCorrupt, off)
			}
			hs.Term = binary.LittleEndian.Uint64(body[1:])
			hs.VotedFor = int64(binary.LittleEndian.Uint64(body[9:]))
		case recEntry:
			if len(body) < 17 {
				return hs, nil, 0, fmt.Errorf("%w: bad entry at %d", ErrCorrupt, off)
			}
			e := Entry{
				Index: binary.LittleEndian.Uint64(body[1:]),
				Term:  binary.LittleEndian.Uint64(body[9:]),
			}
			if len(body) > 17 {
				e.Data = append([]byte(nil), body[17:]...)
			}
			if e.Index > snapIndex {
				// A record for an index we already hold means the log was
				// truncated by a new leader: drop the old suffix.
				if len(entries) > 0 && e.Index <= entries[len(entries)-1].Index {
					entries = entries[:e.Index-entries[0].Index]
				}
				var want uint64
				if len(entries) > 0 {
					want = entries[len(entries)-1].Index + 1
				} else {
					want = snapIndex + 1
				}
				if e.Index != want {
					return hs, nil, 0, fmt.Errorf("%w: entry gap at %d (index %d, want %d)", ErrCorrupt, off, e.Index, want)
				}
				entries = append(entries, e)
			}
		default:
			return hs, nil, 0, fmt.Errorf("%w: unknown record type %d at %d", ErrCorrupt, body[0], off)
		}
		off += headerSize + n
	}
	return hs, entries, off, nil
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

func encodeHardState(hs HardState) []byte {
	b := make([]byte, 17)
	b[0] = recHardState
	binary.LittleEndian.PutUint64(b[1:], hs.Term)
	binary.LittleEndian.PutUint64(b[9:], uint64(hs.VotedFor))
	return b
}

func encodeEntry(e Entry) []byte {
	b := make([]byte, 17+len(e.Data))
	b[0] = recEntry
	binary.LittleEndian.PutUint64(b[1:], e.Index)
	binary.LittleEndian.PutUint64(b[9:], e.Term)
	copy(b[17:], e.Data)
	return b
}

func writeRecord(w io.Writer, body []byte) error {
	var hdr [headerSize]byte
	binary.LittleEndian.PutUint32(hdr[0:], uint32(len(body)))
	binary.LittleEndian.PutUint32(hdr[4:], crc32.Checksum(body, crcTable))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(body)
	return err
}

var errClosed = errors.New("wal: closed")

// SetHardState durably records term and vote (write + fsync).
func (s *Storage) SetHardState(hs HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errClosed
	}
	if err := writeRecord(s.w, encodeHardState(hs)); err != nil {
		return err
	}
	if err := s.w.Flush(); err != nil {
		return err
	}
	return s.fsync(s.f)
}

// Append buffers entries. An entry whose index is not past the current last
// index implicitly truncates the log at that point on replay. Call Sync to
// make the entries durable.
func (s *Storage) Append(entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errClosed
	}
	for _, e := range entries {
		if err := writeRecord(s.w, encodeEntry(e)); err != nil {
			return err
		}
	}
	return nil
}

// Sync flushes buffered records and fsyncs the WAL. The fsync itself runs
// without holding the lock so appends can keep going (group commit).
func (s *Storage) Sync() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errClosed
	}
	if err := s.w.Flush(); err != nil {
		s.mu.Unlock()
		return err
	}
	f := s.f
	s.syncing++
	s.mu.Unlock()

	err := s.fsync(f)

	s.mu.Lock()
	s.syncing--
	s.cond.Broadcast()
	s.mu.Unlock()
	return err
}

func (s *Storage) fsync(f *os.File) error {
	if s.opts.NoSync {
		return nil
	}
	return f.Sync()
}

// SaveSnapshot atomically writes snap, then rewrites the WAL to contain only
// hs and the entries after the snapshot (log compaction).
func (s *Storage) SaveSnapshot(snap Snapshot, remaining []Entry, hs HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.syncing > 0 {
		s.cond.Wait()
	}
	if s.closed {
		return errClosed
	}
	if err := s.w.Flush(); err != nil {
		return err
	}
	if err := s.writeSnapshotFile(snap); err != nil {
		return err
	}

	tmp := filepath.Join(s.dir, walFile+".tmp")
	nf, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(nf, 256<<10)
	err = writeRecord(bw, encodeHardState(hs))
	for _, e := range remaining {
		if err != nil {
			break
		}
		err = writeRecord(bw, encodeEntry(e))
	}
	if err == nil {
		err = bw.Flush()
	}
	if err == nil {
		err = s.fsync(nf)
	}
	if err != nil {
		nf.Close()
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, filepath.Join(s.dir, walFile)); err != nil {
		nf.Close()
		return err
	}
	if err := s.syncDir(); err != nil {
		nf.Close()
		return err
	}
	s.f.Close()
	s.f = nf
	s.w = bufio.NewWriterSize(nf, 256<<10)
	return nil
}

func (s *Storage) writeSnapshotFile(snap Snapshot) error {
	tmp := filepath.Join(s.dir, snapFile+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	hdr := make([]byte, 32)
	binary.LittleEndian.PutUint32(hdr[0:], snapMagic)
	binary.LittleEndian.PutUint64(hdr[4:], snap.Index)
	binary.LittleEndian.PutUint64(hdr[12:], snap.Term)
	binary.LittleEndian.PutUint64(hdr[20:], uint64(len(snap.Data)))
	c := crc32.Checksum(hdr[:28], crcTable)
	c = crc32.Update(c, crcTable, snap.Data)
	binary.LittleEndian.PutUint32(hdr[28:], c)
	if _, err = f.Write(hdr); err == nil {
		_, err = f.Write(snap.Data)
	}
	if err == nil {
		err = s.fsync(f)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, filepath.Join(s.dir, snapFile)); err != nil {
		return err
	}
	return s.syncDir()
}

func readSnapshot(path string) (*Snapshot, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(data) < 32 || binary.LittleEndian.Uint32(data[0:]) != snapMagic {
		return nil, fmt.Errorf("%w: bad snapshot header", ErrCorrupt)
	}
	n := binary.LittleEndian.Uint64(data[20:])
	if uint64(len(data)-32) != n {
		return nil, fmt.Errorf("%w: snapshot length mismatch", ErrCorrupt)
	}
	c := crc32.Checksum(data[:28], crcTable)
	c = crc32.Update(c, crcTable, data[32:])
	if c != binary.LittleEndian.Uint32(data[28:]) {
		return nil, fmt.Errorf("%w: snapshot checksum mismatch", ErrCorrupt)
	}
	return &Snapshot{
		Index: binary.LittleEndian.Uint64(data[4:]),
		Term:  binary.LittleEndian.Uint64(data[12:]),
		Data:  append([]byte(nil), data[32:]...),
	}, nil
}

func (s *Storage) syncDir() error {
	if s.opts.NoSync {
		return nil
	}
	d, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Close flushes and closes the WAL. Buffered but unsynced records may be lost,
// exactly as in a crash.
func (s *Storage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.syncing > 0 {
		s.cond.Wait()
	}
	if s.closed {
		return nil
	}
	s.closed = true
	return s.f.Close()
}
