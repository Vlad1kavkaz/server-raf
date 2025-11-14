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
		return nil
	}
	// гарантируем наличие каталога
	if err := os.MkdirAll(filepath.Dir(r.tmpPath), 0o755); err != nil {
		return err
	}
	f, err := os.Create(r.tmpPath)
	log.Printf("[recorder] opening %s", r.tmpPath)
	if err != nil {
		return err
	}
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
		return os.ErrInvalid
	}
	_, err := r.f.Write(payload)
	log.Printf("[recorder] writing %d bytes to %s", len(payload), r.final)

	return err
}

func (r *RawRecorder) Finalize() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.f == nil {
		return nil
	}
	_ = r.f.Sync()
	_ = r.f.Close()
	r.f = nil
	return os.Rename(r.tmpPath, r.final)
}

func NewRawRecorderAt(final string) *RawRecorder {
	return &RawRecorder{
		tmpPath: final + ".tmp",
		final:   final,
	}
}
