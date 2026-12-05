package wal

import (
	"encoding/binary"
	"fmt"

	"baseDB/internal/page"
)

// A change is the page and meta records of one mini-transaction, packed to
// travel through the replicated log (internal/repl) instead of the local
// log. Each node applies it as a local mini-transaction of its own, which
// logs it again in that node's log with that node's LSNs (week 11).
//
//	base u64 | records...
//
// base is the replicated log index the change was computed against: the
// leader's LastAppliedIndex when it built it. A node applies the change
// only on top of exactly that state, since the records are byte ranges of
// pages as they were then.
//
// The records use the log's own encoding (length, CRC32C, payload), with
// LSN = their offset inside the change, so a damaged change is detected.
// Only PAGE and META records may appear.

// EncodeChange packs recs (PAGE and META records) with their base index.
func EncodeChange(base uint64, recs []*Record) ([]byte, error) {
	out := binary.LittleEndian.AppendUint64(nil, base)
	for _, r := range recs {
		if r.Type != TypePage && r.Type != TypeMeta {
			return nil, fmt.Errorf("wal: a change holds only PAGE and META records, not %v", r.Type)
		}
		c := *r
		c.LSN = page.LSN(len(out))
		var err error
		if out, err = c.appendTo(out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// DecodeChange unpacks a change. The records alias b.
func DecodeChange(b []byte) (base uint64, recs []Record, err error) {
	if len(b) < 8 {
		return 0, nil, fmt.Errorf("%w: change of %d bytes", ErrCorrupt, len(b))
	}
	base = binary.LittleEndian.Uint64(b)
	for off := 8; off < len(b); {
		if len(b)-off < recordHeaderSize {
			return 0, nil, fmt.Errorf("%w: change truncated at byte %d", ErrCorrupt, off)
		}
		n := int(binary.LittleEndian.Uint32(b[off+offLength:]))
		if n < recordHeaderSize || n > len(b)-off {
			return 0, nil, fmt.Errorf("%w: change record at byte %d has length %d", ErrCorrupt, off, n)
		}
		r, err := decodeRecord(b[off:off+n], page.LSN(off))
		if err != nil {
			return 0, nil, err
		}
		if r.Type != TypePage && r.Type != TypeMeta {
			return 0, nil, fmt.Errorf("%w: %v record in a change", ErrCorrupt, r.Type)
		}
		recs = append(recs, r)
		off += n
	}
	return base, recs, nil
}
