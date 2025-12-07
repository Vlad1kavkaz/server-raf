package udp

import (
	"log"
	"net"
	"os"
	"time"

	"server/internal/store" // ← если путь другой, поправь
)

type Server struct {
	addr       string
	table      *sessionTable
	store      *store.Store
	recordsDir string
}

// New — теперь принимает хранилище и директорию для файлов.
// Пример из main.go:
//
//	srv := udp.New(":5000", st, "records")
func New(addr string, st *store.Store, recordsDir string) *Server {
	// гарантируем наличие директории для записей
	if recordsDir == "" {
		recordsDir = "records"
	}
	if err := os.MkdirAll(recordsDir, 0o755); err != nil {
		log.Printf("mkdir %s: %v", recordsDir, err)
	}

	return &Server{
		addr:       addr,
		table:      newSessionTable(30*time.Second, st, recordsDir), // таймаут молчания (GC)
		store:      st,
		recordsDir: recordsDir,
	}
}

func (s *Server) Run() error {
	conn, err := net.ListenPacket("udp", s.addr)
	if err != nil {
		return err
	}
	defer func(conn net.PacketConn) {
		_ = conn.Close()
	}(conn)

	// буферы сокета
	if uc, ok := conn.(*net.UDPConn); ok {
		_ = uc.SetReadBuffer(1 << 20) // 1 МБ
		_ = uc.SetWriteBuffer(1 << 20)
	}

	buf := make([]byte, 65535)
	log.Println("UDP listening on", s.addr)

	// фоновая уборка сессий
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	go func() {
		for range ticker.C {
			s.table.gc()
		}
	}()

	for {
		n, addr, err := conn.ReadFrom(buf)
		if err != nil {
			log.Println("read err:", err)
			continue
		}
		if n < 38 {
			log.Printf("skip short packet (%d bytes) from %s", n, addr)
			continue
		}

		pkt, err := ParsePacket(buf[:n])
		if err != nil {
			log.Println("parse err:", err)
			continue
		}

		// HELLO (payload=0): только регистрируем пира/сессию и ждём второго
		if pkt.PayloadLen == 0 {
			s.table.upsertPeer(pkt.SessionID, pkt.DeviceID, addr)
			continue
		}

		// есть полезная нагрузка — регистрируем пиров, возможно спарим
		dst, pairedNow := s.table.upsertPeer(pkt.SessionID, pkt.DeviceID, addr)
		if pairedNow && dst != nil {
			log.Printf("PAIRED sess=%x A=%s B=%s", pkt.SessionID, addr, dst.addr)
		}

		// пишем ТОЛЬКО когда есть payload (не на HELLO)
		s.table.appendPayload(pkt.SessionID, pkt.Payload)

		// если второй ещё не пришёл — ждём
		if dst == nil {
			log.Printf("waiting pair sess=%x dev=%x seq=%d from=%s",
				pkt.SessionID, pkt.DeviceID, pkt.Seq, addr)
			continue
		}

		// форвардим ПОЛНЫЙ пакет (хедер+payload) как есть
		if _, werr := conn.WriteTo(buf[:n], dst.addr); werr != nil {
			log.Println("write err:", werr)
			continue
		}

		log.Printf("forward %dB sess=%x %s -> %s (seq=%d dev=%x)",
			n, pkt.SessionID, addr, dst.addr, pkt.Seq, pkt.DeviceID)

		statsTicker := time.NewTicker(1 * time.Minute)
		defer statsTicker.Stop()
		go func() {
			for range statsTicker.C {
				s.table.logActive()
			}
		}()
	}
}
