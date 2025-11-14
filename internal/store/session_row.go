package store

// Такой же shape используем в /api/sessions и для SSE.
type SessionRow struct {
	SessionID    string   `json:"session_id"`
	File         string   `json:"file"`
	StartedAt    int64    `json:"started_at"` // unix ms
	Duration     int      `json:"duration"`   // sec
	Bytes        int64    `json:"bytes"`
	Status       string   `json:"status"`
	Participants []string `json:"participants,omitempty"`
	AIP          string   `json:"a_ip,omitempty"`
	BIP          string   `json:"b_ip,omitempty"`
}
