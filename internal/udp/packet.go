package udp

import (
	"bytes"
	"encoding/binary"
	"io"
)

type Packet struct {
	SessionID  [16]byte
	DeviceID   [8]byte
	Seq        uint32
	Timestamp  uint64
	PayloadLen uint16
	Payload    []byte
}

func ParsePacket(data []byte) (*Packet, error) {
	p := &Packet{}
	buf := bytes.NewReader(data)

	if err := binary.Read(buf, binary.BigEndian, &p.SessionID); err != nil {
		return nil, err
	}
	if err := binary.Read(buf, binary.BigEndian, &p.DeviceID); err != nil {
		return nil, err
	}
	if err := binary.Read(buf, binary.BigEndian, &p.Seq); err != nil {
		return nil, err
	}
	if err := binary.Read(buf, binary.BigEndian, &p.Timestamp); err != nil {
		return nil, err
	}
	if err := binary.Read(buf, binary.BigEndian, &p.PayloadLen); err != nil {
		return nil, err
	}

	if p.PayloadLen > 0 {
		p.Payload = make([]byte, p.PayloadLen)
		if _, err := io.ReadFull(buf, p.Payload); err != nil && err != io.EOF {
			return nil, err
		}
	} else {
		p.Payload = nil
	}
	return p, nil
}
