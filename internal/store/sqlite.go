package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type Session struct {
	SessionID    string   `json:"session_id"`
	File         string   `json:"file"`
	StartedAtMs  int64    `json:"started_at"`
	Duration     int      `json:"duration"`
	Bytes        int64    `json:"bytes"`
	Status       string   `json:"status"`
	Participants []string `json:"participants"`
	AIP          string   `json:"a_ip"`
	BIP          string   `json:"b_ip"`
}

type ListParams struct {
	Q      string
	State  string
	Period string
	Sort   string
	Page   int
	Limit  int
}

type Store struct {
	DB *sql.DB
	n  *notifier
}

func OpenSQLite(path string) (*Store, error) {
	dsn := path + "?_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return &Store{DB: db, n: newNotifier()}, nil
}
func (s *Store) Close() error { return s.DB.Close() }

func (s *Store) ListSessions(ctx context.Context, p ListParams) ([]Session, error) {
	where := []string{"1=1"}
	args := []any{}

	if p.State != "" {
		where = append(where, "status = ?")
		args = append(args, p.State)
	}
	switch p.Period {
	case "7d":
		where = append(where, "started_at >= ?")
		args = append(args, time.Now().Add(-7*24*time.Hour).UnixMilli())
	case "30d":
		where = append(where, "started_at >= ?")
		args = append(args, time.Now().Add(-30*24*time.Hour).UnixMilli())
	}

	if p.Q != "" {
		q := "%" + p.Q + "%"
		where = append(where, "(id LIKE ? OR a_device LIKE ? OR b_device LIKE ? OR a_ip LIKE ? OR b_ip LIKE ?)")
		args = append(args, q, q, q, q, q)
	}

	order := "started_at DESC"
	switch p.Sort {
	case "time-asc":
		order = "started_at ASC"
	case "dur-desc":
		order = "duration_sec DESC"
	case "dur-asc":
		order = "duration_sec ASC"
	case "size-desc":
		order = "bytes DESC"
	case "size-asc":
		order = "bytes ASC"
	}

	limit := p.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	page := p.Page
	if page < 1 {
		page = 1
	}
	offset := (page - 1) * limit

	qry := fmt.Sprintf(`
SELECT id, file, started_at, duration_sec, bytes, status, a_device, b_device, a_ip, b_ip
FROM sessions
WHERE %s
ORDER BY %s
LIMIT ? OFFSET ?`, strings.Join(where, " AND "), order)
	args = append(args, limit, offset)

	rows, err := s.DB.QueryContext(ctx, qry, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]Session, 0, limit)
	for rows.Next() {
		var it Session
		var aDev, bDev string
		if err := rows.Scan(&it.SessionID, &it.File, &it.StartedAtMs, &it.Duration, &it.Bytes, &it.Status, &aDev, &bDev, &it.AIP, &it.BIP); err != nil {
			return nil, err
		}
		it.Participants = []string{aDev, bDev}
		out = append(out, it)
	}
	return out, rows.Err()
}

func (s *Store) SubscribeNewSessions() (chan SessionRow, func()) {
	return s.n.subscribe()
}

func (s *Store) PublishNewSession(row SessionRow) {
	if s.n != nil {
		s.n.publish(row)
	}
}
