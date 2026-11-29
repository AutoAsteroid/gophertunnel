package minecraft

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sandertv/gophertunnel/minecraft/protocol/packet"
)

type testPipeConn struct {
	net.Conn
	aborted atomic.Bool
	closed  atomic.Bool
}

func (c *testPipeConn) Abort() error {
	c.aborted.Store(true)
	return c.Conn.Close()
}

func (c *testPipeConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

type testPipeNetwork struct {
	dial func(ctx context.Context, address string) (net.Conn, error)
}

func (n testPipeNetwork) DialContext(ctx context.Context, address string) (net.Conn, error) {
	return n.dial(ctx, address)
}

func (n testPipeNetwork) PingContext(context.Context, string) ([]byte, error) {
	return nil, errors.New("unsupported")
}

func (n testPipeNetwork) Listen(string) (NetworkListener, error) {
	return nil, errors.New("unsupported")
}

func encodeTestPacket(t *testing.T, pk packet.Packet) []byte {
	t.Helper()
	var buf bytes.Buffer
	h := &packet.Header{PacketID: pk.ID()}
	if err := h.Write(&buf); err != nil {
		t.Fatalf("write packet header: %v", err)
	}
	pk.Marshal(DefaultProtocol.NewWriter(&buf, 0))
	return buf.Bytes()
}

func TestDialTimeoutClosesTransport(t *testing.T) {
	for _, stage := range []string{"before_network_settings", "after_login"} {
		t.Run(stage, func(t *testing.T) {
			clientSide, serverSide := net.Pipe()
			defer serverSide.Close()

			wrappedClient := &testPipeConn{Conn: clientSide}
			netImpl := testPipeNetwork{
				dial: func(context.Context, string) (net.Conn, error) {
					return wrappedClient, nil
				},
			}

			serverDone := make(chan struct{})
			go func() {
				defer close(serverDone)
				dec := packet.NewDecoder(serverSide)
				enc := packet.NewEncoder(serverSide)
				// Read RequestNetworkSettings.
				if _, err := dec.Decode(); err != nil {
					return
				}
				if stage == "before_network_settings" {
					// Stall until the client closes its transport on timeout.
					_, _ = dec.Decode()
					return
				}
				// Send NetworkSettings, read Login, then stall until client aborts.
				if err := enc.Encode([][]byte{encodeTestPacket(t, &packet.NetworkSettings{
					CompressionThreshold: 65535,
					CompressionAlgorithm: packet.SnappyCompression.EncodeCompression(),
				})}); err != nil {
					return
				}
				enc.EnableCompression(packet.SnappyCompression, 65535)
				dec.EnableCompression(packet.SnappyCompression, 0)
				if _, err := dec.Decode(); err != nil {
					return
				}
				_, _ = dec.Decode()
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			_, err := Dialer{
				ErrorLog:             slog.New(slog.DiscardHandler),
				DisablePortFollowing: true,
			}.DialContextNetwork(ctx, netImpl, "127.0.0.1:42069")
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected context.DeadlineExceeded, got %v", err)
			}
			if !wrappedClient.aborted.Load() && !wrappedClient.closed.Load() {
				t.Fatal("expected underlying transport to be aborted or closed when DialContextNetwork times out")
			}

			select {
			case <-serverDone:
			case <-time.After(time.Second):
				t.Fatal("server peer did not observe transport closure after dial timeout")
			}
		})
	}
}

func TestDialEmptyDisconnectMessageIncludesReason(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	defer serverSide.Close()

	wrappedClient := &testPipeConn{Conn: clientSide}
	netImpl := testPipeNetwork{
		dial: func(context.Context, string) (net.Conn, error) {
			return wrappedClient, nil
		},
	}

	go func() {
		dec := packet.NewDecoder(serverSide)
		enc := packet.NewEncoder(serverSide)
		if _, err := dec.Decode(); err != nil {
			return
		}
		_ = enc.Encode([][]byte{encodeTestPacket(t, &packet.Disconnect{
			Reason:                  packet.DisconnectReasonStaleConnectionBeingReplaced,
			HideDisconnectionScreen: false,
			Message:                 "",
		})})
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	_, err := Dialer{
		ErrorLog:             slog.New(slog.DiscardHandler),
		DisablePortFollowing: true,
	}.DialContextNetwork(ctx, netImpl, "127.0.0.1:42069")

	var disc DisconnectError
	if !errors.As(err, &disc) {
		t.Fatalf("expected DisconnectError, got %v", err)
	}
	if disc.Error() == "" {
		t.Fatalf("expected non-empty DisconnectError message containing reason, got empty string")
	}
}
