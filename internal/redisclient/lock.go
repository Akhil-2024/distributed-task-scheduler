package redisclient

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type Lock struct {
	client *redis.Client
	key    string
	token  string
}

var releaseScript = redis.NewScript(`
	if redis.call("GET", KEYS[1]) == ARGV[1] then
		return redis.call("DEL", KEYS[1])
	end
	return 0
`)

// TryLock attempts to acquire a distributed lock.
// Only one caller can hold the lock at a time.
func TryLock(
	ctx context.Context,
	client *redis.Client,
	key string,
	ttl time.Duration,
) (*Lock, bool, error) {

	if client == nil || key == "" || ttl <= 0 {
		return nil, false, errors.New("invalid lock parameters")
	}

	tokenBytes := make([]byte, 16)

	if _, err := rand.Read(tokenBytes); err != nil {
		return nil, false, err
	}

	token := hex.EncodeToString(tokenBytes)

	acquired, err := client.SetNX(
		ctx,
		"lock:"+key,
		token,
		ttl,
	).Result()

	if err != nil {
		return nil, false, fmt.Errorf("acquire Redis lock: %w", err)
	}

	if !acquired {
		return nil, false, nil
	}

	return &Lock{
		client: client,
		key:    "lock:" + key,
		token:  token,
	}, true, nil
}

// Unlock removes the lock only if we still own it.
func (l *Lock) Unlock(ctx context.Context) error {
	if l == nil {
		return errors.New("nil Redis lock")
	}

	return releaseScript.Run(
		ctx,
		l.client,
		[]string{l.key},
		l.token,
	).Err()
}
