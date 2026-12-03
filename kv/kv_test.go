package kv

import "testing"

func TestOpEncodingRoundTrip(t *testing.T) {
	cases := []Op{
		{Kind: OpPut, Key: "k", Value: "v", ClientID: 7, Seq: 1},
		{Kind: OpAppend, Key: "", Value: "only-value", ClientID: 1 << 60, Seq: 99},
		{Kind: OpDelete, Key: "key with spaces / ünïcode", ClientID: 3, Seq: 2},
	}
	for _, want := range cases {
		got, err := decodeOp(want.encode())
		if err != nil || got != want {
			t.Fatalf("round trip %+v -> %+v (%v)", want, got, err)
		}
	}
	if _, err := decodeOp([]byte{1, 2, 3}); err == nil {
		t.Fatal("expected error for short op")
	}
}

func TestDuplicateWritesApplyOnce(t *testing.T) {
	s := &Server{data: map[string]string{}, lastSeq: map[uint64]uint64{}}
	s.apply(Op{Kind: OpAppend, Key: "k", Value: "a", ClientID: 1, Seq: 1})
	s.apply(Op{Kind: OpAppend, Key: "k", Value: "a", ClientID: 1, Seq: 1}) // retry
	s.apply(Op{Kind: OpAppend, Key: "k", Value: "b", ClientID: 2, Seq: 1}) // other client
	s.apply(Op{Kind: OpAppend, Key: "k", Value: "c", ClientID: 1, Seq: 2})
	if got := s.data["k"]; got != "abc" {
		t.Fatalf("got %q, want %q", got, "abc")
	}
}

func TestSnapshotRestore(t *testing.T) {
	s := &Server{data: map[string]string{"x": "1"}, lastSeq: map[uint64]uint64{5: 9}}
	b := s.encodeState()
	r := &Server{}
	r.restore(b)
	if r.data["x"] != "1" || r.lastSeq[5] != 9 {
		t.Fatalf("restore mismatch: %+v %+v", r.data, r.lastSeq)
	}
}
