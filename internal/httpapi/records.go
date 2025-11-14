package httpapi

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
)

// ----- WAV ReadSeeker, который склеивает заголовок и .pcm -----

type wavConcat struct {
	hdr       []byte   // 44-байтовый WAV header
	f         *os.File // открытый .pcm
	pos       int64    // текущая позиция в виртуальном файле (hdr + pcm)
	pcmSize   int64    // размер pcm в байтах
	totalSize int64    // 44 + pcmSize
}

func newWavConcat(pcm *os.File, sampleRate, channels, bitsPerSample int) (*wavConcat, error) {
	fi, err := pcm.Stat()
	if err != nil {
		return nil, err
	}
	if fi.IsDir() {
		return nil, os.ErrInvalid
	}
	pcmSize := fi.Size()
	hdr := buildWavHeader(uint32(pcmSize), uint32(sampleRate), uint16(channels), uint16(bitsPerSample))
	return &wavConcat{
		hdr:       hdr,
		f:         pcm,
		pos:       0,
		pcmSize:   pcmSize,
		totalSize: int64(len(hdr)) + pcmSize,
	}, nil
}

func (w *wavConcat) Read(p []byte) (int, error) {
	if w.pos >= w.totalSize {
		return 0, io.EOF
	}
	// читаем сперва из заголовка
	if w.pos < int64(len(w.hdr)) {
		n := copy(p, w.hdr[w.pos:])
		w.pos += int64(n)
		// если помещается только часть хедера — вернёмся позже
		if n < len(p) {
			m, err := w.Read(p[n:])
			return n + m, err
		}
		return n, nil
	}
	// дальше читаем из файла
	off := w.pos - int64(len(w.hdr))
	if _, err := w.f.Seek(off, io.SeekStart); err != nil {
		return 0, err
	}
	n, err := w.f.Read(p)
	w.pos += int64(n)
	return n, err
}

func (w *wavConcat) Seek(offset int64, whence int) (int64, error) {
	var base int64
	switch whence {
	case io.SeekStart:
		base = 0
	case io.SeekCurrent:
		base = w.pos
	case io.SeekEnd:
		base = w.totalSize
	default:
		return 0, os.ErrInvalid
	}
	npos := base + offset
	if npos < 0 {
		return 0, os.ErrInvalid
	}
	if npos > w.totalSize {
		npos = w.totalSize
	}
	w.pos = npos
	return w.pos, nil
}

func (w *wavConcat) Size() int64 { return w.totalSize }

// Формируем минимальный WAV header (RIFF/WAVE/fmt /data) под PCM16 mono @ 48000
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
	// Subchunk1Size (16 for PCM)
	putU32LE(h[16:20], 16)
	// AudioFormat (1 = PCM)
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

// ----- HTTP -----

type RecordsHandler struct {
	Dir string // папка с файлами (e.g. "records")
}

func (h *RecordsHandler) Routes() chi.Router {
	r := chi.NewRouter()
	r.Get("/{file}", h.getFile)
	return r
}

func (h *RecordsHandler) getFile(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "file")

	// Безопасность: только basename
	if name == "" || name != filepath.Base(name) || strings.Contains(name, "..") || strings.ContainsAny(name, `/\`) {
		http.Error(w, "bad file name", http.StatusBadRequest)
		return
	}

	full := filepath.Join(h.Dir, name)
	f, err := os.Open(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			http.NotFound(w, r)
		} else {
			http.Error(w, "open error", http.StatusInternalServerError)
		}
		return
	}
	// Закроем в конце (для .wav тоже: underlying файл тот же)
	defer f.Close()

	fi, err := f.Stat()
	if err != nil || fi.IsDir() {
		http.NotFound(w, r)
		return
	}

	ext := strings.ToLower(filepath.Ext(name))

	// === Если PCM — отдаём как WAV на лету (48kHz, mono, 16-bit) ===
	if ext == ".pcm" || ext == ".raw" {
		// Сборка ReadSeeker: [WAV header]+[PCM]
		const (
			sampleRate    = 48000
			channels      = 1
			bitsPerSample = 16
		)
		ws, err := newWavConcat(f, sampleRate, channels, bitsPerSample)
		if err != nil {
			http.Error(w, "wav wrap error: "+err.Error(), http.StatusInternalServerError)
			return
		}

		// Заголовки
		w.Header().Set("Content-Type", "audio/wav")
		w.Header().Set("Accept-Ranges", "bytes")

		// Имя файла для save-as: меняем расширение на .wav
		outName := strings.TrimSuffix(name, filepath.Ext(name)) + ".wav"
		if r.URL.Query().Get("dl") == "1" {
			w.Header().Set("Content-Disposition", "attachment; filename="+strconv.Quote(outName))
		} else {
			w.Header().Set("Content-Disposition", "inline; filename="+strconv.Quote(outName))
		}

		// Модтайм берём из исходного PCM
		mod := fi.ModTime().UTC()

		// ServeContent сам разрулит Range, используя наш ReadSeeker (есть Seek и известный размер)
		http.ServeContent(w, r, outName, mod, ws)
		return
	}

	// === Иначе — обычная раздача по расширению (как было) ===
	ctype := mime.TypeByExtension(ext)
	if ctype == "" {
		// лёгкий сниффинг
		buf := make([]byte, 512)
		n, _ := f.Read(buf)
		ctype = http.DetectContentType(buf[:n])
		_, _ = f.Seek(0, io.SeekStart)
	}
	w.Header().Set("Content-Type", ctype)
	if r.URL.Query().Get("dl") == "1" {
		w.Header().Set("Content-Disposition", `attachment; filename="`+name+`"`)
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Disposition", "inline; filename="+strconv.Quote(name))

	http.ServeContent(w, r, name, fi.ModTime().UTC(), f)
}
