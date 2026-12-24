package consensus

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	pb "github.com/KareemAraide/distributed-systems-41/gen/paxos/v1"
	"google.golang.org/protobuf/proto"
)

// Every record replaces the complete vote of one slot. A partial final write
// cannot have been acknowledged. Reject corruption in a complete record.
type journal struct {
	mu     sync.Mutex
	f      *os.File
	votes  map[uint64]*pb.Vote
	used   uint64
	failed error
}

func openJournal(path string) (*journal, bool, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, false, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	restart := errors.Is(err, os.ErrExist)
	if restart {
		f, err = os.OpenFile(path, os.O_RDWR, 0600)
	}
	if err != nil {
		return nil, false, err
	}
	j := &journal{f: f, votes: make(map[uint64]*pb.Vote)}
	if restart {
		err = j.restore()
	} else {
		var d *os.File
		if d, err = os.Open(dir); err == nil {
			err = d.Sync()
			d.Close()
		}
	}
	if err != nil {
		f.Close()
		return nil, false, err
	}
	return j, restart, nil
}

func (j *journal) restore() error {
	var offset int64
	var head [8]byte
	for {
		_, err := io.ReadFull(j.f, head[:])
		if err == io.EOF {
			return nil
		}
		if err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
		n := binary.BigEndian.Uint32(head[:4])
		if n == 0 || n > 8<<20 {
			return fmt.Errorf("invalid journal record at %d", offset)
		}
		b := make([]byte, n)
		if _, err = io.ReadFull(j.f, b); err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}
		r := new(pb.Record)
		if crc32.ChecksumIEEE(b) != binary.BigEndian.Uint32(head[4:]) || proto.Unmarshal(b, r) != nil || r.Vote == nil || r.Vote.Promised < r.Vote.Accepted {
			return fmt.Errorf("corrupt vote at %d", offset)
		}
		j.votes[r.Slot] = r.Vote
		j.used = max(j.used, r.Slot+1)
		offset += 8 + int64(n)
	}
	if err := j.f.Truncate(offset); err != nil {
		return err
	}
	_, err := j.f.Seek(offset, io.SeekStart)
	return err
}

func (j *journal) high() uint64 { j.mu.Lock(); defer j.mu.Unlock(); return j.used }

// Called under mu. A failed write fences this acceptor until restart.
func (j *journal) store(slot uint64, v *pb.Vote) (*pb.Vote, error) {
	b, err := proto.Marshal(&pb.Record{Slot: slot, Vote: v})
	if err != nil {
		return nil, err
	}
	h := binary.BigEndian.AppendUint32(nil, uint32(len(b)))
	h = binary.BigEndian.AppendUint32(h, crc32.ChecksumIEEE(b))
	if _, err = j.f.Write(append(h, b...)); err == nil {
		err = j.f.Sync()
	}
	if err != nil {
		j.failed = err
		return nil, err
	}
	j.votes[slot] = v
	j.used = max(j.used, slot+1)
	return v, nil
}

// The proposer publishes its own durable promise before sending Prepare.
// Only this node can issue (round * N + self + 1), even over a restart.
func (j *journal) begin(slot, above uint64, n, id int) (*pb.Ballot, *pb.Vote, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.failed != nil {
		return nil, nil, j.failed
	}
	old := j.votes[slot]
	floor := max(above, old.GetPromised())
	number := (floor/uint64(n)+1)*uint64(n) + uint64(id) + 1
	if number <= floor {
		return nil, nil, errors.New("ballots exhausted")
	}
	b := &pb.Ballot{Slot: slot, Number: number}
	v, err := j.store(slot, &pb.Vote{Promised: number, Accepted: old.GetAccepted(), Value: old.GetValue()})
	return b, v, err
}

// A higher promise is a rejection. Equal requests are idempotent.
func (j *journal) vote(b *pb.Ballot, accept bool, x *pb.Value) (*pb.Vote, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.failed != nil {
		return nil, j.failed
	}
	if b.GetNumber() == 0 {
		return nil, errors.New("invalid ballot")
	}
	old := j.votes[b.Slot]
	if old.GetPromised() > b.Number {
		return old, nil
	}
	if !accept {
		if old.GetPromised() == b.Number {
			return old, nil
		}
		return j.store(b.Slot, &pb.Vote{Promised: b.Number, Accepted: old.GetAccepted(), Value: old.GetValue()})
	}
	if old.GetAccepted() == b.Number {
		if !proto.Equal(old.Value, x) {
			return nil, errors.New("two values in one ballot")
		}
		return old, nil
	}
	return j.store(b.Slot, &pb.Vote{Promised: b.Number, Accepted: b.Number, Value: x})
}
