package utils

import (
	"slices"
	"strings"
)

// SplitRedisAddrs returns the credentials in the first address, and the addresses without them.
// The format is [[username:]password@]host:port. The slice passed is not changed, as the same
// one is often used for the broker, the backend and the lock.
func SplitRedisAddrs(addrs []string) (hosts []string, username, password string) {
	hosts = slices.Clone(addrs)

	at := strings.LastIndex(addrs[0], "@")
	if at < 0 {
		return hosts, "", ""
	}
	hosts[0] = addrs[0][at+1:]

	username, password, found := strings.Cut(addrs[0][:at], ":")
	if !found {
		return hosts, "", username
	}
	return hosts, username, password
}
