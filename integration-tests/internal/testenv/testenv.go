// Package testenv starts the services needed by integration tests in Docker
// containers.
//
// Each service is started lazily, the first time a test asks for it, and is then
// shared by all tests of that package. Containers are removed by the
// testcontainers reaper once the test process exits.
package testenv

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	rabbitMQImage  = "rabbitmq:4-alpine"
	redisImage     = "redis:8-alpine"
	memcachedImage = "memcached:1.6-alpine"
	mongoDBImage   = "mongo:8"
	pubSubImage    = "google/cloud-sdk:596.0.1-emulators"
	elasticMQImage = "softwaremill/elasticmq-native:1.7.1"

	startupTimeout = 3 * time.Minute

	// unreachableAMQPURL refuses connections straight away.
	unreachableAMQPURL = "amqp://guest:guest@127.0.0.1:1/"

	// AMQPURLSeparator separates the URLs returned by RabbitMQWithFailover.
	AMQPURLSeparator = ","
)

// legacyRabbitMQConfig permits transient non-exclusive queues, which recent versions
// of RabbitMQ reject by default. The AMQP result backend of machinery v1 needs them.
const legacyRabbitMQConfig = "deprecated_features.permit.transient_nonexcl_queues = true\n"

// service is a container shared by all tests in a package.
type service struct {
	image string
	port  string
	opts  []testcontainers.ContainerCustomizer

	once sync.Once
	addr string
	err  error
}

var (
	rabbitMQOptions = []testcontainers.ContainerCustomizer{
		// The port opens before the broker accepts clients, so wait for the log too.
		testcontainers.WithWaitStrategyAndDeadline(startupTimeout,
			wait.ForLog("Server startup complete"),
			wait.ForListeningPort("5672/tcp"),
		),
	}
	rabbitMQ       = &service{image: rabbitMQImage, port: "5672/tcp", opts: rabbitMQOptions}
	legacyRabbitMQ = &service{
		image: rabbitMQImage,
		port:  "5672/tcp",
		opts: append([]testcontainers.ContainerCustomizer{
			testcontainers.WithFiles(testcontainers.ContainerFile{
				Reader:            strings.NewReader(legacyRabbitMQConfig),
				ContainerFilePath: "/etc/rabbitmq/conf.d/20-machinery.conf",
				FileMode:          0o644,
			}),
		}, rabbitMQOptions...),
	}
	redis = &service{
		image: redisImage,
		port:  "6379/tcp",
		opts: []testcontainers.ContainerCustomizer{
			testcontainers.WithWaitStrategyAndDeadline(startupTimeout,
				wait.ForLog("Ready to accept connections"),
				wait.ForListeningPort("6379/tcp"),
			),
		},
	}
	memcached = &service{
		image: memcachedImage,
		port:  "11211/tcp",
		opts: []testcontainers.ContainerCustomizer{
			testcontainers.WithWaitStrategyAndDeadline(startupTimeout,
				wait.ForListeningPort("11211/tcp"),
			),
		},
	}
	mongoDB = &service{
		image: mongoDBImage,
		port:  "27017/tcp",
		opts: []testcontainers.ContainerCustomizer{
			testcontainers.WithWaitStrategyAndDeadline(startupTimeout,
				wait.ForLog("Waiting for connections"),
				wait.ForListeningPort("27017/tcp"),
			),
		},
	}
	pubSub = &service{
		image: pubSubImage,
		port:  "8085/tcp",
		opts: []testcontainers.ContainerCustomizer{
			testcontainers.WithCmd("gcloud", "beta", "emulators", "pubsub", "start", "--host-port=0.0.0.0:8085"),
			testcontainers.WithWaitStrategyAndDeadline(startupTimeout,
				wait.ForLog("Server started, listening on"),
				wait.ForListeningPort("8085/tcp"),
			),
		},
	}
	elasticMQ = &service{
		image: elasticMQImage,
		port:  "9324/tcp",
		opts: []testcontainers.ContainerCustomizer{
			testcontainers.WithWaitStrategyAndDeadline(startupTimeout,
				wait.ForListeningPort("9324/tcp"),
			),
		},
	}
)

// address starts the service unless it is already running and returns its
// host:port. It fails the test if the service can not be started, tests must
// never be silently skipped because of a missing service.
func (s *service) address(t testing.TB) string {
	t.Helper()

	s.once.Do(func() {
		s.addr, s.err = s.start()
	})
	if s.err != nil {
		t.Fatalf("could not start %s: %v", s.image, s.err)
	}

	return s.addr
}

func (s *service) start() (string, error) {
	// Not the context of the test, the container has to outlive it.
	ctx := context.Background()

	opts := append([]testcontainers.ContainerCustomizer{testcontainers.WithExposedPorts(s.port)}, s.opts...)
	container, err := testcontainers.Run(ctx, s.image, opts...)
	if err != nil {
		return "", err
	}

	return container.PortEndpoint(ctx, s.port, "")
}

// RabbitMQ returns an AMQP URL of a running RabbitMQ.
func RabbitMQ(t testing.TB) string {
	t.Helper()
	return fmt.Sprintf("amqp://guest:guest@%s/", rabbitMQ.address(t))
}

// RabbitMQWithFailover returns a list of AMQP URLs separated by AMQPURLSeparator.
// The first one is unreachable, which forces clients to fail over to the second.
func RabbitMQWithFailover(t testing.TB) string {
	t.Helper()
	return unreachableAMQPURL + AMQPURLSeparator + RabbitMQ(t)
}

// LegacyRabbitMQ is like RabbitMQ, for machinery v1.
func LegacyRabbitMQ(t testing.TB) string {
	t.Helper()
	return fmt.Sprintf("amqp://guest:guest@%s/", legacyRabbitMQ.address(t))
}

// LegacyRabbitMQWithFailover is like RabbitMQWithFailover, for machinery v1.
func LegacyRabbitMQWithFailover(t testing.TB) string {
	t.Helper()
	return unreachableAMQPURL + AMQPURLSeparator + LegacyRabbitMQ(t)
}

// Redis returns host:port of a running Redis.
func Redis(t testing.TB) string {
	t.Helper()
	return redis.address(t)
}

// RedisSocket returns a path to a unix socket connected to a running Redis.
//
// Unix sockets can not be shared with containers when Docker runs in a VM (for
// example on macOS), so the socket is served by the test process and proxied to
// the container.
func RedisSocket(t testing.TB) string {
	t.Helper()
	addr := Redis(t)

	// t.TempDir() can exceed the maximum length of a unix socket path.
	dir, err := os.MkdirTemp("", "redis")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })

	path := filepath.Join(dir, "redis.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })

	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			go proxy(client, addr)
		}
	}()

	return path
}

// proxy copies data between client and addr until either side disconnects.
func proxy(client net.Conn, addr string) {
	defer client.Close()

	server, err := net.Dial("tcp", addr)
	if err != nil {
		return
	}
	defer server.Close()

	done := make(chan struct{}, 2)
	go func() {
		io.Copy(server, client)
		done <- struct{}{}
	}()
	go func() {
		io.Copy(client, server)
		done <- struct{}{}
	}()
	<-done
}

// Memcached returns host:port of a running Memcached.
func Memcached(t testing.TB) string {
	t.Helper()
	return memcached.address(t)
}

// MongoDB returns a URL of a running MongoDB.
func MongoDB(t testing.TB) string {
	t.Helper()
	return fmt.Sprintf("mongodb://%s", mongoDB.address(t))
}

// PubSub returns host:port of a running Google Cloud Pub/Sub emulator.
func PubSub(t testing.TB) string {
	t.Helper()
	return pubSub.address(t)
}

// SQS returns an endpoint of a running ElasticMQ, an SQS compatible server.
func SQS(t testing.TB) string {
	t.Helper()
	return fmt.Sprintf("http://%s", elasticMQ.address(t))
}
