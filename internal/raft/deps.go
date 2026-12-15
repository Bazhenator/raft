package raft

import "github.com/Bazhenator/raft/internal/models"

// Dependencies of the logic layer. They are declared here, by the consumer,
// so raft doesn't import transport or storage implementations.

// Transport sends RPCs to other nodes. Implemented by transport/httptransport.Client.
type Transport interface {
	RequestVote(addr string, args models.RequestVoteArgs) (models.RequestVoteReply, error)
	AppendEntries(addr string, args models.AppendEntriesArgs) (models.AppendEntriesReply, error)
	Status(addr string) (models.Status, error)
}

// Storage keeps currentTerm, votedFor and the log. Implemented by storage.Memory.
// Not safe for concurrent use: Node calls it under n.mu.
type Storage interface {
	CurrentTerm() int
	SetCurrentTerm(term int)
	VotedFor() int
	SetVotedFor(id int)

	LastIndex() int
	LastLogInfo() (index, term int)
	TermAt(index int) (term int, ok bool)
	Entry(index int) (models.LogEntry, bool)
	EntriesFrom(index int) []models.LogEntry
	TruncateFrom(index int)
	Append(entries ...models.LogEntry)
}

// StateMachine is what committed commands are applied to. Implemented by statemachine.KV.
// Raft doesn't know the command format: it passes LogEntry.Command as is.
// The result is opaque too: Raft writes it to the node's log and gives it back to the
// Submit call that proposed the command (on the leader).
type StateMachine interface {
	Apply(command []byte) any
}
