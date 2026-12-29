package protocol

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func BenchmarkWriteFrame(b *testing.B) {
	f := &Frame{Type: FrameData, Payload: make([]byte, 32768)}
	b.ReportAllocs()
	b.SetBytes(int64(len(f.Payload)))
	for i := 0; i < b.N; i++ {
		if err := WriteFrame(io.Discard, f); err != nil {
			b.Fatal(err)
		}
	}
}

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }

func TestWriteFrame(t *testing.T) {
	f := &Frame{Type: FrameData, Payload: []byte("payload")}
	var buf bytes.Buffer
	if err := WriteFrame(&buf, f); err != nil || !bytes.Equal(buf.Bytes(), EncodeFrame(f)) {
		t.Fatalf("unexpected encoded frame %x: %v", buf.Bytes(), err)
	}
	if err := WriteFrame(shortWriter{}, f); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write: %v", err)
	}
	if err := WriteFrame(io.Discard, &Frame{Payload: make([]byte, 65536)}); err == nil {
		t.Fatal("accepted unrepresentable length")
	}
}

func TestMaxDatagramLength(t *testing.T) {
	old := MaxFramePayloadSize
	defer SetMaxFramePayloadSize(old)
	SetMaxFramePayloadSize(65535)
	wire := EncodeFrame(&Frame{Type: FrameData, Payload: make([]byte, 65535)})
	if _, err := ParseFrameFromDatagram(wire); err != nil {
		t.Fatal(err)
	}
}
