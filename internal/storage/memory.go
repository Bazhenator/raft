// Package storage is the data layer of a Raft node: the state that
// paper calls "persistent" (currentTerm, votedFor, log[]).
//
// By the course requirements the log is in-memory only: nothing is ever
// written to disk, so after a process restart the node starts with an empty log.
// The rest of the code sees it only through raft.Storage.
package storage

import "github.com/Bazhenator/raft/internal/models"

// NoVote is votedFor when the node hasn't voted in the current term.
const NoVote = -1

// Memory keeps currentTerm, votedFor and the log in memory (no disk).
// It is NOT safe for concurrent use: the caller (raft.Node) holds its own mutex.
type Memory struct {
	currentTerm int
	votedFor    int
	log         []models.LogEntry // log[0] is a fictive record: real indices start from 1
}

// NewMemory creates an empty storage: term 0, no vote, empty log.
func NewMemory() *Memory {
	return &Memory{
		votedFor: NoVote,
		log:      []models.LogEntry{{Term: 0}},
	}
}

func (m *Memory) CurrentTerm() int        { return m.currentTerm }
func (m *Memory) SetCurrentTerm(term int) { m.currentTerm = term }
func (m *Memory) VotedFor() int           { return m.votedFor }
func (m *Memory) SetVotedFor(id int)      { m.votedFor = id }

// LastIndex is the index of the last log entry (0 for an empty log).
func (m *Memory) LastIndex() int { return len(m.log) - 1 }

// LastLogInfo returns index and term of the last log entry.
func (m *Memory) LastLogInfo() (index, term int) {
	index = m.LastIndex()
	return index, m.log[index].Term
}

// TermAt returns the term of entry index. ok is false if there is no such entry.
func (m *Memory) TermAt(index int) (term int, ok bool) {
	if index < 0 || index > m.LastIndex() {
		return 0, false
	}
	return m.log[index].Term, true
}

// Entry returns entry index. ok is false if there is no such entry.
func (m *Memory) Entry(index int) (e models.LogEntry, ok bool) {
	if index < 1 || index > m.LastIndex() {
		return models.LogEntry{}, false
	}
	return m.log[index], true
}

// EntriesFrom returns a copy of entries index..last.
func (m *Memory) EntriesFrom(index int) []models.LogEntry {
	if index < 1 || index > m.LastIndex() {
		return nil
	}
	return append([]models.LogEntry(nil), m.log[index:]...)
}

// TruncateFrom deletes entry index and everything after it.
func (m *Memory) TruncateFrom(index int) {
	if index >= 1 && index <= m.LastIndex() {
		m.log = m.log[:index]
	}
}

// Append adds entries to the end of the log.
func (m *Memory) Append(entries ...models.LogEntry) {
	m.log = append(m.log, entries...)
}
