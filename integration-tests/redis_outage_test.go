package integration_test

import (
	"bytes"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RichardKnop/machinery/integration-tests/internal/testenv"
	"github.com/RichardKnop/machinery/v2"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/tasks"

	nullbackend "github.com/RichardKnop/machinery/v2/backends/null"
	brokersiface "github.com/RichardKnop/machinery/v2/brokers/iface"
	redisbroker "github.com/RichardKnop/machinery/v2/brokers/redis"
	eagerlock "github.com/RichardKnop/machinery/v2/locks/eager"
)

// unreliableProxy forwards connections to addr, and can simulate outages
type unreliableProxy struct {
	addr     string
	target   string
	mu       sync.Mutex
	down     bool
	refused  int
	sessions map[*proxySession]struct{}
	fault    *proxyFault
}

// proxyFault starts an outage when a command is sent
type proxyFault struct {
	commands []string // in lower case
	forward  bool     // Redis runs the command, only its reply is lost
	started  chan struct{}
}

// startOutage returns the fault if data contains its command. It only happens once.
func (p *unreliableProxy) startOutage(data []byte) *proxyFault {
	p.mu.Lock()
	defer p.mu.Unlock()

	fault := p.fault
	if fault == nil || !slices.ContainsFunc(fault.commands, func(command string) bool {
		return bytes.Contains(bytes.ToLower(data), []byte(command))
	}) {
		return nil
	}
	p.fault, p.down = nil, true
	return fault
}

type proxySession struct {
	client, server net.Conn
	frozen         chan struct{} // closed to drop all data without closing the connection
}

func newUnreliableProxy(t *testing.T, target string) *unreliableProxy {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &unreliableProxy{addr: listener.Addr().String(), target: target, sessions: make(map[*proxySession]struct{})}
	t.Cleanup(func() {
		listener.Close()
		p.setDown(true)
	})
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			p.serve(client)
		}
	}()
	return p
}

func (p *unreliableProxy) serve(client net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.down {
		p.refused++
		client.Close()
		return
	}
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		client.Close()
		return
	}
	s := &proxySession{client: client, server: server, frozen: make(chan struct{})}
	p.sessions[s] = struct{}{}
	go s.copy(server, client, p.startOutage, func() { p.setDown(true) })
	go s.copy(client, server, func([]byte) *proxyFault { return nil }, nil)
}

func (s *proxySession) copy(dst, src net.Conn, startOutage func([]byte) *proxyFault, closeAll func()) {
	buffer := make([]byte, 4096)
	for {
		n, err := src.Read(buffer)
		select {
		case <-s.frozen:
			if err != nil {
				return
			}
			continue
		default:
		}
		if err != nil {
			s.client.Close()
			s.server.Close()
			return
		}
		if fault := startOutage(buffer[:n]); fault != nil {
			if fault.forward {
				s.client.Close()
				dst.Write(buffer[:n])
				time.Sleep(100 * time.Millisecond) // for Redis to run it
			}
			closeAll()
			close(fault.started)
			return
		}
		if _, err := dst.Write(buffer[:n]); err != nil {
			return
		}
	}
}

// setDown closes all connections, and refuses new ones while it is down
func (p *unreliableProxy) setDown(down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.down = down
	if down {
		for s := range p.sessions {
			s.client.Close()
			s.server.Close()
			delete(p.sessions, s)
		}
	}
}

// freeze drops all data of the open connections, like a lost network connection
func (p *unreliableProxy) freeze() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for s := range p.sessions {
		close(s.frozen)
		delete(p.sessions, s)
	}
}

func (p *unreliableProxy) refusedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.refused
}

func TestRedisOutages(t *testing.T) {
	addr := testenv.Redis(t)

	for name, newBroker := range map[string]func(cnf *config.Config, addr string) brokersiface.Broker{
		"redigo": func(cnf *config.Config, addr string) brokersiface.Broker {
			return redisbroker.New(cnf, addr, "", "", "", 0)
		},
		"go-redis": func(cnf *config.Config, addr string) brokersiface.Broker {
			return redisbroker.NewGR(cnf, []string{addr}, 0)
		},
	} {
		// start returns a function sending a task which waits until it was run
		start := func(t *testing.T) (*unreliableProxy, chan error, func()) {
			proxy := newUnreliableProxy(t, addr)
			id := "outage_" + uuid.NewString() // tests running in parallel must not share it
			cnf := &config.Config{
				DefaultQueue:  id,
				NoUnixSignals: true,
				// The other settings have to use safe defaults
				Redis: &config.RedisConfig{DelayedTasksKey: id + "_delayed"},
			}
			server := machinery.NewServer(cnf, newBroker(cnf, proxy.addr), nullbackend.New(), eagerlock.New())
			ran := make(chan struct{}, 10)
			require.NoError(t, server.RegisterTask("task", func() error {
				ran <- struct{}{}
				return nil
			}))
			// Sends tasks without using the proxy
			sender := machinery.NewServer(cnf, newBroker(cnf, addr), nullbackend.New(), eagerlock.New())

			worker := server.NewWorker("worker", 1)
			errs := make(chan error, 100_000)
			worker.SetErrorHandler(func(err error) { errs <- err })
			stopped := make(chan error, 1)
			worker.LaunchAsync(stopped)
			t.Cleanup(func() {
				go worker.Quit()
				select {
				case <-stopped:
				case <-time.After(20 * time.Second):
					t.Error("The worker did not stop")
				}
			})

			run := func() {
				t.Helper()

				_, err := sender.SendTask(&tasks.Signature{Name: "task"})
				require.NoError(t, err)
				select {
				case <-ran:
				case <-time.After(30 * time.Second):
					t.Fatal("The task was not run")
				}
			}
			run()
			return proxy, errs, run
		}

		t.Run(name+", connections closed", func(t *testing.T) {
			t.Parallel()

			proxy, errs, run := start(t)
			for range 2 {
				refused := proxy.refusedCount()
				proxy.setDown(true)
				select {
				case err := <-errs:
					assert.Error(t, err)
				case <-time.After(10 * time.Second):
					t.Error("The error handler was not called")
				}
				time.Sleep(2 * time.Second)
				// go-redis tries several times for each command
				assert.Less(t, proxy.refusedCount()-refused, 100, "Connection attempts during the outage")

				proxy.setDown(false)
				run()
			}
		})

		t.Run(name+", connections lost", func(t *testing.T) {
			t.Parallel()

			proxy, _, run := start(t)
			proxy.freeze()
			// Redis could send a task to a connection it does not know to be lost
			time.Sleep(3 * time.Second)
			run()
		})
	}
}
