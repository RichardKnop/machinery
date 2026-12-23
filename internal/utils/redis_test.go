package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSplitRedisAddrs(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ addr, host, username, password string }{
		{"host:6379", "host:6379", "", ""},
		{"pass@host:6379", "host:6379", "", "pass"},
		{"p@ss@host:6379", "host:6379", "", "p@ss"},
		{"user:pass@host:6379", "host:6379", "user", "pass"},
		{"user:p@s:s@host:6379", "host:6379", "user", "p@s:s"},
		{":p:ss@host:6379", "host:6379", "", "p:ss"},
	} {
		t.Run(tc.addr, func(t *testing.T) {
			t.Parallel()

			addrs := []string{tc.addr, "other:6379"}
			hosts, username, password := SplitRedisAddrs(addrs)
			assert.Equal(t, []string{tc.host, "other:6379"}, hosts)
			assert.Equal(t, tc.username, username)
			assert.Equal(t, tc.password, password)
			assert.Equal(t, []string{tc.addr, "other:6379"}, addrs, "addresses of the caller were changed")
		})
	}
}
