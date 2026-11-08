// Package classify decides whether a piece of user text is allowed, flagged
// for review, or blocked. It runs a fast rules stage first and an optional,
// slower model stage second, under a per-message time budget.
package classify

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Message is one piece of user-generated text, as it arrives on the input
// topic. The Kafka record key is the conversation ID, so all messages of one
// conversation land on the same partition and keep their order.
type Message struct {
	ID             string `json:"id"`
	ConversationID string `json:"conversation_id"`
	Text           string `json:"text"`
}

// ErrMalformed is wrapped by every parse failure. Retrying a parse can't
// succeed, so the pipeline sends these straight to the dead-letter topic.
var ErrMalformed = errors.New("malformed message")

// ParseMessage decodes a message and checks the fields the pipeline relies on.
func ParseMessage(b []byte) (Message, error) {
	var m Message
	if err := json.Unmarshal(b, &m); err != nil {
		return Message{}, fmt.Errorf("%w: %v", ErrMalformed, err)
	}
	if m.ID == "" {
		// The ID is the verdict's key. Without it we can't make output idempotent.
		return Message{}, fmt.Errorf("%w: missing id", ErrMalformed)
	}
	return m, nil
}

// Decision is the outcome for one message, ordered by severity.
type Decision string

const (
	Allow Decision = "allow"
	Flag  Decision = "flag"  // send to human review
	Block Decision = "block" // do not deliver
)

func (d Decision) severity() int {
	switch d {
	case Allow:
		return 0
	case Flag:
		return 1
	case Block:
		return 2
	}
	return -1 // unknown: never valid
}

// Stricter returns the more severe of two decisions.
func Stricter(a, b Decision) Decision {
	if b.severity() > a.severity() {
		return b
	}
	return a
}

// Verdict is what the pipeline writes to the output topic, keyed by message ID.
//
// It never contains the message text or the PII values, only their types.
// It also contains no wall-clock time, so classifying the same message twice
// with a deterministic classifier gives byte-identical verdicts. That is what
// makes a redelivered message harmless.
type Verdict struct {
	MessageID       string   `json:"message_id"`
	ConversationID  string   `json:"conversation_id"`
	Decision        Decision `json:"decision"`
	Categories      []string `json:"categories,omitempty"`
	PII             []string `json:"pii,omitempty"`
	Stage           string   `json:"stage"`              // "rules" or "rules+model"
	Degraded        bool     `json:"degraded,omitempty"` // model stage was skipped because it was slow or down
	DegradedReason  string   `json:"degraded_reason,omitempty"`
	SourcePartition int32    `json:"source_partition"`
	SourceOffset    int64    `json:"source_offset"`
}
