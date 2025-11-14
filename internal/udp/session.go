package udp

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"server/internal/store"
)

type peer struct {
	addr     net.Addr
	deviceID [8]byte
	lastSeen time.Time
}

type session struct {
	id        [16]byte
	a         *peer
	b         *peer
	rec       *RawRecorder
	createdAt time.Time
	fileName  string // basename, например "abcdef...1234.pcm"
}

type sessionTable struct {
	mu         sync.RWMutex
	sessions   map[[16]byte]*session
	timeout    time.Duration
	store      *store.Store
	recordsDir string
}

func newSessionTable(timeout time.Duration, st *store.Store, recordsDir string) *sessionTable {
	return &sessionTable{
		sessions:   make(map[[16]byte]*session),
		timeout:    timeout,
		store:      st,
		recordsDir: recordsDir,
	}
}

// upsertPeer: обновляет/создаёт сессию и возвращает назначение (куда форвардить).
// Возвращает dst (второй пир) и флаг, что пара только что собралась.
func (t *sessionTable) upsertPeer(sid [16]byte, devID [8]byte, addr net.Addr) (dst *peer, pairedNow bool) {
	now := time.Now()

	t.mu.Lock()
	defer t.mu.Unlock()

	s, ok := t.sessions[sid]
	if !ok {
		s = &session{
			id:        sid,
			createdAt: now,
			// финальное имя файла — привязываем к sid (твой RawRecorder пишет .pcm)
			fileName: fmt.Sprintf("%x.pcm", sid),
		}
		t.sessions[sid] = s

		// БД: вставка активной сессии
		t.insertActiveRow(s, devID, addr)
	}

	hadA := s.a != nil
	hadB := s.b != nil

	// Привязываем адрес/девайс к слоту a/b
	if s.a == nil || s.a.addr.String() == addr.String() || s.a.deviceID == devID {
		s.a = &peer{addr: addr, deviceID: devID, lastSeen: now}
		// Обновим A в БД на случай, если это первый пакет после HELLO
		t.updateParticipantsRow(s)
	} else if s.b == nil || s.b.addr.String() == addr.String() || s.b.deviceID == devID {
		s.b = &peer{addr: addr, deviceID: devID, lastSeen: now}
		// Обновим B в БД
		t.updateParticipantsRow(s)
	} else {
		// Оба заняты — заменяем того, кто дольше молчал
		if now.Sub(s.a.lastSeen) > now.Sub(s.b.lastSeen) {
			s.a = &peer{addr: addr, deviceID: devID, lastSeen: now}
		} else {
			s.b = &peer{addr: addr, deviceID: devID, lastSeen: now}
		}
		t.updateParticipantsRow(s)
	}

	// Куда форвардить: на "другого"
	if s.a != nil && s.a.addr.String() == addr.String() {
		dst = s.b
	} else {
		dst = s.a
	}

	pairedNow = (!hadA || !hadB) && (s.a != nil && s.b != nil)
	return
}

// appendPayload: стартует рекордер при первом payload и пишет байты в файл.
func (t *sessionTable) appendPayload(sid [16]byte, payload []byte) {
	if len(payload) == 0 {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	s, ok := t.sessions[sid]
	if !ok {
		s = &session{
			id:        sid,
			createdAt: time.Now(),
			fileName:  fmt.Sprintf("%x.pcm", sid),
		}
		t.sessions[sid] = s
		// На случай, если данные пришли до HELLO — заведём строку в БД.
		t.insertActiveRow(s, [8]byte{}, nil)
	}

	if s.rec == nil {
		// Твоя реализация уже создаёт запись в ./records; оставим прежний конструктор
		// (если ты позже переведёшь на полный путь — поменяешь конструктор тут)
		full := filepath.Join(t.recordsDir, s.fileName)
		s.rec = NewRawRecorderAt(full)
		_ = s.rec.StartIfNeeded()
	}
	_ = s.rec.Append(payload)
}

// gc: удаляет "мертвые" сессии; перед удалением — финализирует файл записи и обновляет БД.
func (t *sessionTable) gc() {
	t.mu.Lock()
	defer t.mu.Unlock()

	deadline := time.Now().Add(-t.timeout)
	for k, s := range t.sessions {
		aliveA := s.a != nil && s.a.lastSeen.After(deadline)
		aliveB := s.b != nil && s.b.lastSeen.After(deadline)
		if !aliveA && !aliveB {
			// финализация файла
			var bytes int64
			if s.rec != nil {
				_ = s.rec.Finalize()
				if fi, err := os.Stat(filepath.Join(t.recordsDir, s.fileName)); err == nil {
					bytes = fi.Size()
				}
			}

			// апдейт строки в БД: duration, bytes, status, file
			t.finishRow(s, int(time.Since(s.createdAt).Seconds()), bytes, true)

			delete(t.sessions, k)
		}
	}
}

/* ======== Блок работы с БД ======== */

func (t *sessionTable) insertActiveRow(s *session, firstDev [8]byte, firstAddr net.Addr) {
	if t.store == nil || t.store.DB == nil {
		return
	}
	id := fmt.Sprintf("%x", s.id)
	aDev := ""
	aIP := ""
	if firstDev != ([8]byte{}) {
		aDev = fmt.Sprintf("%x", firstDev)
	}
	if firstAddr != nil {
		if u, ok := firstAddr.(*net.UDPAddr); ok && u.IP != nil {
			aIP = u.IP.String()
		}
	}
	const q = `
INSERT OR IGNORE INTO sessions
  (id, file, started_at, duration_sec, bytes, status, a_device, b_device, a_ip, b_ip)
VALUES
  (?,  ?,    ?,          0,            0,     'active', ?,        '',       ?,    '')
`
	_, _ = t.store.DB.ExecContext(context.Background(), q,
		id, s.fileName, s.createdAt.UnixMilli(), aDev, aIP)
}

func (t *sessionTable) updateParticipantsRow(s *session) {
	if t.store == nil || t.store.DB == nil {
		return
	}
	id := fmt.Sprintf("%x", s.id)
	aDev, bDev := "", ""
	aIP, bIP := "", ""
	if s.a != nil {
		aDev = fmt.Sprintf("%x", s.a.deviceID)
		if u, ok := s.a.addr.(*net.UDPAddr); ok && u.IP != nil {
			aIP = u.IP.String()
		}
	}
	if s.b != nil {
		bDev = fmt.Sprintf("%x", s.b.deviceID)
		if u, ok := s.b.addr.(*net.UDPAddr); ok && u.IP != nil {
			bIP = u.IP.String()
		}
	}
	const q = `
UPDATE sessions
   SET a_device = CASE WHEN ?<>'' THEN ? ELSE a_device END,
       b_device = CASE WHEN ?<>'' THEN ? ELSE b_device END,
       a_ip     = CASE WHEN ?<>'' THEN ? ELSE a_ip END,
       b_ip     = CASE WHEN ?<>'' THEN ? ELSE b_ip END
 WHERE id = ?
`
	_, _ = t.store.DB.ExecContext(context.Background(), q,
		aDev, aDev, bDev, bDev, aIP, aIP, bIP, bIP, id)
}

func (t *sessionTable) finishRow(s *session, durationSec int, bytes int64, ok bool) {
	if t.store == nil || t.store.DB == nil {
		return
	}
	id := fmt.Sprintf("%x", s.id)
	status := "err"
	if ok {
		status = "ok"
	}
	const q = `
UPDATE sessions
   SET file = ?,
       duration_sec = ?,
       bytes = ?,
       status = ?
 WHERE id = ?
`
	_, _ = t.store.DB.ExecContext(context.Background(), q,
		s.fileName, durationSec, bytes, status, id)

	// --- Паблишим событие для /api/stream ---
	row := store.SessionRow{
		SessionID: id,
		File:      s.fileName,
		StartedAt: s.createdAt.UnixMilli(),
		Duration:  durationSec,
		Bytes:     bytes,
		Status:    status,
	}
	if s.a != nil {
		row.Participants = append(row.Participants, fmt.Sprintf("%x", s.a.deviceID))
		if u, ok := s.a.addr.(*net.UDPAddr); ok && u.IP != nil {
			row.AIP = u.IP.String()
		}
	}
	if s.b != nil {
		row.Participants = append(row.Participants, fmt.Sprintf("%x", s.b.deviceID))
		if u, ok := s.b.addr.(*net.UDPAddr); ok && u.IP != nil {
			row.BIP = u.IP.String()
		}
	}
	t.store.PublishNewSession(row)
}
