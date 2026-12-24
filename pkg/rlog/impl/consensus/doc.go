// Package consensus provides a local ReplicatedLog using a separate two-phase
// Paxos ballot for each instance. Each replica is a proposer, acceptor and
// learner. The fixed majority comes from the cluster configuration.
//
// Propose(i, v) can return a different decision, including a nil gap. Decided
// reports whether an instance is known. The ordered prefix becomes a compactly
// numbered sequence of unique non-nil commands. A restarting node loads its
// journal and recovers missing decisions before SMR replay.
package consensus
