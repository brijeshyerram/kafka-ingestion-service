package models

import "time"

// Message is the inbound JSON structure. Keep flexible: store raw bytes as payload.
type Message struct {
	ID        string                 `json:"id,omitempty"`
	Source    string                 `json:"source,omitempty"`
	EventType string                 `json:"event_type,omitempty"`
	Ts        int64                  `json:"ts,omitempty"`
	Payload   map[string]interface{} `json:"payload,omitempty"`
	Raw       []byte                 `json:"-"`
	Received  time.Time              `json:"-"`
}
