// Package sequencer is a Replicated log ordered by one process that is
// assumed never to fail. It is a complete and correct
// implementation under that assumption, used to run and test everything
// above the consensus (pkg/smr, the service, the cluster) before your own
// consensus (pkg/rlog/impl/consensus) replaces it.
//
// Every TryAppend is committed at once, in the order the calls take the
// lock; the whole log stays in memory (no compaction: the sequencer never
// fails and is only a stand-in). A ref is committed at most once.
//
// PART III — given.
//
// Files:
//
//	replicatedlogservice.go  the ReplicatedLog service (proto/rlog/v1), Part III-B
//	inprocess.go             NewInProcess: the ReplicatedLog service over an
//	                         in-memory connection, with injected faults (tests)
package sequencer
