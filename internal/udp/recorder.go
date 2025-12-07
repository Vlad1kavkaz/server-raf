package udp

import (
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// RawRecorder — тупой аппендер: пишет байты как есть (ciphertext/PCM),
// без заголовков/метаданных. Запись идёт в .tmp, при финализации — atomic rename в .pcm.
type RawRecorder struct {
	mu      sync.Mutex
	f       *os.File
	tmpPath string
	final   string
	started time.Time
}

// NewRawRecorder формирует имя файла по sessionID и времени.
// Каталог по умолчанию: ./records/

func (r *RawRecorder) StartIfNeeded() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.f != nil {
		log.Printf("[recorder] StartIfNeeded: already open %s", r.final)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(r.tmpPath), 0o755); err != nil {
		log.Printf("[recorder] mkdir %s error: %v", filepath.Dir(r.tmpPath), err)
		return err
	}
	f, err := os.Create(r.tmpPath)
	if err != nil {
		log.Printf("[recorder] opening %s error: %v", r.tmpPath, err)
		return err
	}
	log.Printf("[recorder] opening %s -> final %s", r.tmpPath, r.final)
	r.f = f
	r.started = time.Now().UTC()
	return nil
}

func (r *RawRecorder) Append(payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.f == nil {
		log.Printf("[recorder] Append: file is nil for %s, len=%d", r.final, len(payload))
		return os.ErrInvalid
	}
	n, err := r.f.Write(payload)
	if err != nil {
		log.Printf("[recorder] write error %s: wrote=%d want=%d err=%v",
			r.final, n, len(payload), err)
		return err
	}
	log.Printf("[recorder] writing %d bytes to %s", n, r.final)
	return nil
}

func (r *RawRecorder) Finalize() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.f == nil {
		log.Printf("[recorder] Finalize: nothing to close for %s", r.final)
		return nil
	}
	if err := r.f.Sync(); err != nil {
		log.Printf("[recorder] sync error %s: %v", r.tmpPath, err)
	}
	if err := r.f.Close(); err != nil {
		log.Printf("[recorder] close error %s: %v", r.tmpPath, err)
	}
	r.f = nil

	fi, _ := os.Stat(r.tmpPath)
	var sz int64
	if fi != nil {
		sz = fi.Size()
	}
	log.Printf("[recorder] finalize: %s (%d bytes) -> %s", r.tmpPath, sz, r.final)

	if err := os.Rename(r.tmpPath, r.final); err != nil {
		log.Printf("[recorder] rename error %s -> %s: %v", r.tmpPath, r.final, err)
		return err
	}
	return nil
}

func NewRawRecorderAt(final string) *RawRecorder {
	return &RawRecorder{
		tmpPath: final + ".tmp",
		final:   final,
	}
}
