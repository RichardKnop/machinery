package redis

import (
	"crypto/tls"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/v2/config"
	lockiface "github.com/RichardKnop/machinery/v2/locks/iface"
)

var _ lockiface.Lock = Lock{}

func TestTLS(t *testing.T) {
	t.Parallel()

	// Only used for its certificate
	https := httptest.NewTLSServer(nil)
	defer https.Close()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: https.TLS.Certificates})
	require.NoError(t, err)
	defer listener.Close()

	handshake := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		handshake <- conn.(*tls.Conn).Handshake()
	}()

	cnf := &config.Config{TLSConfig: &tls.Config{InsecureSkipVerify: true}}
	lock := New(cnf, []string{listener.Addr().String()}, 0, 1)
	go func() { _ = lock.Lock("key", time.Now().Add(time.Minute).UnixNano()) }()

	select {
	case err := <-handshake:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("The lock did not connect")
	}
}

func TestWithoutRetries(t *testing.T) {
	t.Parallel()

	for _, retries := range []int{0, -1} {
		// Nothing listens on this port
		lock := New(&config.Config{}, []string{"127.0.0.1:1"}, 0, retries)
		assert.Error(t, lock.Lock("key", time.Now().Add(time.Minute).UnixNano()))
		assert.Equal(t, ErrRedisLockFailed, lock.LockWithRetries("key", time.Now().Add(time.Minute).UnixNano()))
	}
}
