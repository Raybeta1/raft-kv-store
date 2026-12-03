// Package kv is a linearizable key-value state machine replicated with Raft.
// Writes go through the Raft log and are deduplicated per client so retries
// apply at most once; reads use ReadIndex and never touch the log.
package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// OpKind is the kind of a write operation.
type OpKind uint8

const (
	OpPut OpKind = iota + 1
	OpAppend
	OpDelete
)

func (k OpKind) String() string {
	switch k {
	case OpPut:
		return "put"
	case OpAppend:
		return "append"
	case OpDelete:
		return "delete"
	}
	return fmt.Sprintf("op(%d)", k)
}

// Op is a write submitted through Raft. (ClientID, Seq) identifies it so a
// retried op is applied only once.
type Op struct {
	Kind     OpKind
	Key      string
	Value    string
	ClientID uint64
	Seq      uint64
}

var errBadOp = errors.New("kv: malformed op")

func (o Op) encode() []byte {
	b := make([]byte, 0, 1+8+8+binary.MaxVarintLen64+len(o.Key)+len(o.Value))
	b = append(b, byte(o.Kind))
	b = binary.LittleEndian.AppendUint64(b, o.ClientID)
	b = binary.LittleEndian.AppendUint64(b, o.Seq)
	b = binary.AppendUvarint(b, uint64(len(o.Key)))
	b = append(b, o.Key...)
	return append(b, o.Value...)
}

func decodeOp(b []byte) (Op, error) {
	if len(b) < 17 {
		return Op{}, errBadOp
	}
	o := Op{
		Kind:     OpKind(b[0]),
		ClientID: binary.LittleEndian.Uint64(b[1:]),
		Seq:      binary.LittleEndian.Uint64(b[9:]),
	}
	n, w := binary.Uvarint(b[17:])
	if w <= 0 || uint64(len(b)-17-w) < n {
		return Op{}, errBadOp
	}
	rest := b[17+w:]
	o.Key = string(rest[:n])
	o.Value = string(rest[n:])
	return o, nil
}
