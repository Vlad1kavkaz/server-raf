package main

import (
	"context"
	_ "database/sql"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/pressly/goose/v3"
	_ "modernc.org/sqlite"

	"server/internal/httpapi"
	"server/internal/store"
	"server/internal/udp"
)

func main() {
	// --- конфиг (можно через env) ---
	httpAddr := env("HTTP_ADDR", ":8080")
	dbPath := env("DB_PATH", "voip.db")
	migDir := env("MIGRATIONS_DIR", "migrations")
	udpAddr := env("UDP_ADDR", ":5000")
	recordsDir := env("RECORDS_DIR", "records")

	// --- миграции SQLite (goose) ---
	if err := migrateUp(dbPath, migDir); err != nil {
		log.Fatalf("migrate: %v", err)
	}

	// --- подключаем стор ---
	st, err := store.OpenSQLite(dbPath)
	if err != nil {
		log.Fatalf("sqlite open: %v", err)
	}
	defer st.Close()

	// --- HTTP роутер ---
	r := chi.NewRouter()
	r.Use(corsAll)

	// /api/sessions (GET) — РУЧКА №1 получение списка записей
	sessions := &httpapi.SessionsHandler{Store: st}
	r.Mount("/api/sessions", sessions.Routes())

	// /records/{file} (GET) — РУЧКА №2 раздача WAV/PCM с Range
	records := &httpapi.RecordsHandler{Dir: recordsDir}
	r.Mount("/records", records.Routes())

	// /api/stream (GET) — РУЧКА №3 раздача новых диалогов
	stream := &httpapi.StreamHandler{Store: st}
	r.Mount("/api/stream", stream.Routes())

	srv := &http.Server{
		Addr:         httpAddr,
		Handler:      r,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// --- контекст и graceful shutdown ---
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// --- стартуем HTTP ---
	go func() {
		log.Printf("[http] listening on %s", httpAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()

	// --- стартуем UDP (твой текущий сервер) ---
	udpSrv := udp.New(udpAddr, st, recordsDir)
	go func() {
		log.Printf("[udp] listening on %s", udpAddr)
		if err := udpSrv.Run(); err != nil {
			// если у тебя есть Close/Stop — можно инициировать стоп остальных тут
			log.Fatalf("udp: %v", err)
		}
	}()

	// --- ждём сигнал, выключаем всё аккуратно ---
	<-ctx.Done()
	log.Printf("shutting down...")

	shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}

	// если в udp есть метод Close/Stop — вызови его тут, чтобы оборвать чтение из сокета.
	// _ = udpSrv.Close()
}

func migrateUp(dbPath, dir string) error {
	db, err := goose.OpenDBWithDriver("sqlite", dbPath)
	if err != nil {
		return err
	}
	defer db.Close()

	if err := goose.SetDialect("sqlite3"); err != nil {
		return err
	}

	abs, _ := filepath.Abs(dir)
	return goose.Up(db, abs)
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// простой CORS на время разработки
func corsAll(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(204)
			return
		}
		next.ServeHTTP(w, r)
	})
}
