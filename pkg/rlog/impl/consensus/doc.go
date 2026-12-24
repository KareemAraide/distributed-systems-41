// Package consensus is where your consensus protocol (e.g. Multi-Paxos)
// implements the Replicated log (proto/rlog/v1), replacing the sequencer
// (pkg/rlog/impl/sequencer). Every node runs it; the SMR library on the same node
// reaches it in-process (smr/consensus/endpoint = local).
//
// # The multi-consensus interface
//
// There are instances i = 0, 1, 2, ...; each one decides a single value:
//
//	Propose(i, v)     propose v in instance i; may be called any number of times
//	Decided(i, v)     event: the decision of instance i is v
//	Destroy(k)        compaction (read only in the assignment): instances up to
//	                  k are never used again
//
// The Replicated log sits on top. TryAppend proposes the command in the next
// instance not known to be decided, and in a later one if another value wins.
// Listen and Iterate deliver the decisions in instance order. A nil decision is
// no entry, and a command decided twice is delivered once, so entry indices are
// 1, 2, 3, ... with no gaps. Acceptor state is written to disk before answering.
//
// Your implementation must pass the conformance suite:
//
//	func TestConformance(t *testing.T) { rlogtest.Run(t, newCluster) }
//
// PART III — TODO: everything. Implement Paxos and the multi-consensus interface
// above, build the ReplicatedLog server on them, and pass pkg/rlog/rlogtest,
// also with lost, delayed and reordered messages and leader changes.
package consensus
