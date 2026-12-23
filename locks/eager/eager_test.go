package eager

import (
	"testing"
	"time"

	"github.com/RichardKnop/machinery/v2/internal/utils"
	lockiface "github.com/RichardKnop/machinery/v2/locks/iface"
	"github.com/stretchr/testify/assert"
)

func TestLock_Lock(t *testing.T) {
	t.Parallel()

	lock := New()
	keyName := utils.GetPureUUID()

	err := lock.Lock(keyName, time.Now().Add(25*time.Second).UnixNano())
	assert.NoError(t, err)
	err = lock.Lock(keyName, time.Now().Add(25*time.Second).UnixNano())
	assert.Error(t, err)
	assert.EqualError(t, err, ErrEagerLockFailed.Error())
}

func TestLock_LockWithRetries(t *testing.T) {
	t.Parallel()

	lock := New()
	lock.interval = 10 * time.Millisecond
	keyName := utils.GetPureUUID()

	err := lock.LockWithRetries(keyName, time.Now().Add(25*time.Second).UnixNano())
	assert.NoError(t, err)
	err = lock.LockWithRetries(keyName, time.Now().Add(25*time.Second).UnixNano())
	assert.Error(t, err)
	assert.EqualError(t, err, ErrEagerLockFailed.Error())
}

func TestLockWithRetriesStopsAfterExpiry(t *testing.T) {
	t.Parallel()

	lock := New()
	lock.interval = 100 * time.Millisecond

	expiry := time.Now().Add(50 * time.Millisecond).UnixNano()
	assert.NoError(t, lock.LockWithRetries("lock", expiry))
	assert.Equal(t, ErrEagerLockFailed, lock.LockWithRetries("lock", expiry))
}

func TestNew(t *testing.T) {
	t.Parallel()

	lock := New()
	assert.Implements(t, (*lockiface.Lock)(nil), lock)
}
