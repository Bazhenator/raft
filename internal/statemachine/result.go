package statemachine

// Result is what applying a command gave. Raft passes it back to the Submit call
// on the leader; the service layer turns it into an answer for the client.
type Result string

const (
	OK Result = "ok"

	NotFound Result = "not_found" // cas: no such key
	Mismatch Result = "mismatch"  // cas: current value != expected, nothing changed

	LeaseHeld    Result = "lease_held"    // lock: the key is leased by another owner
	OwnerRetired Result = "owner_retired" // lock/release: the token expired or was released
	LeaseChanged Result = "lease_changed" // release: lease version changed, nothing released

	BadCommand Result = "bad_command" // the log entry is not a known command
)
