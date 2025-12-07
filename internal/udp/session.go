package udp

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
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
// gc: удаляет "мертвые" сессии; перед удалением — финализирует запись,
// конвертит .pcm → .wav и обновляет БД.
func (t *sessionTable) gc() {
	t.mu.Lock()
	defer t.mu.Unlock()

	deadline := time.Now().Add(-t.timeout)
	for k, s := range t.sessions {
		aliveA := s.a != nil && s.a.lastSeen.After(deadline)
		aliveB := s.b != nil && s.b.lastSeen.After(deadline)
		if aliveA || aliveB {
			continue
		}

		var bytes int64

		// 1) финализируем PCM-файл (RawRecorder переименует .tmp → .pcm)
		if s.rec != nil {
			_ = s.rec.Finalize()
		}

		// 2) путь к исходному PCM
		pcmPath := filepath.Join(t.recordsDir, s.fileName)

		if fi, err := os.Stat(pcmPath); err == nil && !fi.IsDir() {
			// 3) считаем имя .wav на основе basename
			base := strings.TrimSuffix(s.fileName, filepath.Ext(s.fileName))
			wavName := base + ".wav"
			wavPath := filepath.Join(t.recordsDir, wavName)

			// 4) конвертим PCM → WAV
			if err := pcmToWav(pcmPath, wavPath); err != nil {
				log.Printf("[udp] pcmToWav(%s -> %s) error: %v", pcmPath, wavPath, err)
				// fallback: если конверт не удался — пишем размер исходного pcm
				bytes = fi.Size()
			} else if wfi, err := os.Stat(wavPath); err == nil && !wfi.IsDir() {
				// успех: размер и имя файла — по .wav
				bytes = wfi.Size()
				s.fileName = wavName
				// исходный PCM можно удалить
				_ = os.Remove(pcmPath)
			}
		}

		// 5) апдейт строки в БД: duration, bytes, status, file
		t.finishRow(s, int(time.Since(s.createdAt).Seconds()), bytes, true)
		log.Printf("[recorder] session %s saved as %s (%d bytes)\n", s.id, s.fileName, bytes)
		delete(t.sessions, k)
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
	if _, err := t.store.DB.ExecContext(context.Background(), q,
		id, s.fileName, s.createdAt.UnixMilli(), aDev, aIP); err != nil {
		log.Printf("[db] insertActiveRow id=%s error: %v", id, err)
	}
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
   SET a_device = CASE WHEN ? != '' THEN ? ELSE a_device END,
       b_device = CASE WHEN ? != '' THEN ? ELSE b_device END,
       a_ip     = CASE WHEN ? != '' THEN ? ELSE a_ip END,
       b_ip     = CASE WHEN ? != '' THEN ? ELSE b_ip END
 WHERE id = ?
`
	if _, err := t.store.DB.ExecContext(context.Background(), q,
		aDev, aDev, bDev, bDev, aIP, aIP, bIP, bIP, id); err != nil {
		log.Printf("[db] updateParticipantsRow id=%s error: %v", id, err)
	}
}

func (t *sessionTable) finishRow(s *session, durationSec int, bytes int64, ok bool) {
	if t.store == nil || t.store.DB == nil {
		log.Printf("[db] finishRow: no DB connection for session %x", s.id)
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

	// --- SQL UPDATE ---
	_, err := t.store.DB.ExecContext(
		context.Background(),
		q,
		s.fileName,
		durationSec,
		bytes,
		status,
		id,
	)
	if err != nil {
		log.Printf("[db] finishRow ERROR id=%s file=%s dur=%d bytes=%d status=%s err=%v",
			id, s.fileName, durationSec, bytes, status, err)
		return
	}

	// --- Успешное обновление ---
	log.Printf("[db] finishRow OK id=%s file=%s dur=%d bytes=%d status=%s",
		id, s.fileName, durationSec, bytes, status)

	// --- Готовим SessionRow для SSE ---
	row := store.SessionRow{
		SessionID: id,
		File:      s.fileName,
		StartedAt: s.createdAt.UnixMilli(),
		Duration:  durationSec,
		Bytes:     bytes,
		Status:    status,
	}

	// A участник
	if s.a != nil {
		row.AIP = fmt.Sprintf("%x", s.a.deviceID)
		if u, ok := s.a.addr.(*net.UDPAddr); ok && u.IP != nil {
			row.AIP = u.IP.String()
		}
	}

	// B участник
	if s.b != nil {
		row.BIP = fmt.Sprintf("%x", s.b.deviceID)
		if u, ok := s.b.addr.(*net.UDPAddr); ok && u.IP != nil {
			row.BIP = u.IP.String()
		}
	}

	// --- Отправка события в /api/stream ---
	t.store.PublishNewSession(row)
	log.Printf("[db] finishRow publish SSE id=%s file=%s", id, s.fileName)
}

func pcmToWav(pcmPath, wavPath string) error {
	const (
		sampleRate    = 48000
		channels      = 1
		bitsPerSample = 16
	)

	pcm, err := os.Open(pcmPath)
	if err != nil {
		return err
	}
	defer pcm.Close()

	fi, err := pcm.Stat()
	if err != nil {
		return err
	}
	if fi.IsDir() {
		return os.ErrInvalid
	}
	pcmSize := fi.Size()

	hdr := buildWavHeader(
		uint32(pcmSize),
		uint32(sampleRate),
		uint16(channels),
		uint16(bitsPerSample),
	)

	// Пишем во временный файл, потом атомарно переименуем
	tmpPath := wavPath + ".tmp"
	wav, err := os.Create(tmpPath)
	if err != nil {
		return err
	}

	if _, err := wav.Write(hdr); err != nil {
		wav.Close()
		return err
	}
	if _, err := io.Copy(wav, pcm); err != nil {
		wav.Close()
		return err
	}
	if err := wav.Sync(); err != nil {
		wav.Close()
		return err
	}
	if err := wav.Close(); err != nil {
		return err
	}

	return os.Rename(tmpPath, wavPath)
}

// Минимальный WAV header (RIFF/WAVE/fmt /data) под PCM16
func buildWavHeader(pcmBytes uint32, sampleRate uint32, channels uint16, bitsPerSample uint16) []byte {
	const wavHeaderSize = 44
	byteRate := sampleRate * uint32(channels) * uint32(bitsPerSample) / 8
	blockAlign := channels * bitsPerSample / 8
	riffSize := 36 + pcmBytes

	h := make([]byte, wavHeaderSize)
	// ChunkID "RIFF"
	copy(h[0:4], []byte("RIFF"))
	// ChunkSize
	putU32LE(h[4:8], riffSize)
	// Format "WAVE"
	copy(h[8:12], []byte("WAVE"))
	// Subchunk1ID "fmt "
	copy(h[12:16], []byte("fmt "))
	// Subchunk1Size = 16 (PCM)
	putU32LE(h[16:20], 16)
	// AudioFormat = 1 (PCM)
	putU16LE(h[20:22], 1)
	// NumChannels
	putU16LE(h[22:24], channels)
	// SampleRate
	putU32LE(h[24:28], sampleRate)
	// ByteRate
	putU32LE(h[28:32], byteRate)
	// BlockAlign
	putU16LE(h[32:34], blockAlign)
	// BitsPerSample
	putU16LE(h[34:36], bitsPerSample)
	// Subchunk2ID "data"
	copy(h[36:40], []byte("data"))
	// Subchunk2Size
	putU32LE(h[40:44], pcmBytes)
	return h
}

func putU16LE(b []byte, v uint16) { b[0], b[1] = byte(v), byte(v>>8) }
func putU32LE(b []byte, v uint32) {
	b[0], b[1], b[2], b[3] = byte(v), byte(v>>8), byte(v>>16), byte(v>>24)
}

func (t *sessionTable) logActive() {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if len(t.sessions) == 0 {
		log.Printf("[sess] active: none")
		return
	}

	log.Printf("[sess] active sessions: %d", len(t.sessions))
	now := time.Now()
	for _, s := range t.sessions {
		var aDev, bDev, aIP, bIP string
		var aLast, bLast time.Time
		if s.a != nil {
			aDev = fmt.Sprintf("%x", s.a.deviceID)
			if u, ok := s.a.addr.(*net.UDPAddr); ok && u.IP != nil {
				aIP = u.IP.String()
			}
			aLast = s.a.lastSeen
		}
		if s.b != nil {
			bDev = fmt.Sprintf("%x", s.b.deviceID)
			if u, ok := s.b.addr.(*net.UDPAddr); ok && u.IP != nil {
				bIP = u.IP.String()
			}
			bLast = s.b.lastSeen
		}
		log.Printf("[sess] active sess=%x age=%ds a_dev=%s a_ip=%s last=%s b_dev=%s b_ip=%s last=%s",
			s.id,
			int(now.Sub(s.createdAt).Seconds()),
			aDev, aIP, aLast.Format(time.RFC3339),
			bDev, bIP, bLast.Format(time.RFC3339),
		)
	}
}
