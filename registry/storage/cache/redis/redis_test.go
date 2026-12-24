package redis

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/distribution"
	"github.com/docker/distribution/registry/storage/cache/cachecheck"
	"github.com/garyburd/redigo/redis"
	"github.com/opencontainers/go-digest"
)

var redisAddr string

func init() {
	flag.StringVar(&redisAddr, "test.registry.storage.cache.redis.addr", "", "configure the address of a test instance of redis")
}

// TestRedisLayerInfoCache exercises a live redis instance using the cache
// implementation.
func TestRedisBlobDescriptorCacheProvider(t *testing.T) {
	if redisAddr == "" {
		// fallback to an environement variable
		redisAddr = os.Getenv("TEST_REGISTRY_STORAGE_CACHE_REDIS_ADDR")
	}

	if redisAddr == "" {
		// skip if still not set
		t.Skip("please set -test.registry.storage.cache.redis.addr to test layer info cache against redis")
	}

	pool := &redis.Pool{
		Dial: func() (redis.Conn, error) {
			return redis.Dial("tcp", redisAddr)
		},
		MaxIdle:   1,
		MaxActive: 2,
		TestOnBorrow: func(c redis.Conn, t time.Time) error {
			_, err := c.Do("PING")
			return err
		},
		Wait: false, // if a connection is not available, proceed without cache.
	}

	// Clear the database
	conn := pool.Get()
	if _, err := conn.Do("FLUSHDB"); err != nil {
		t.Fatalf("unexpected error flushing redis db: %v", err)
	}
	conn.Close()

	cachecheck.CheckBlobDescriptorCache(t, NewRedisBlobDescriptorCacheProvider(pool))
}

func TestRepositoryScopedClearRevokesRepositoryMembership(t *testing.T) {
	t.Run("in-memory", func(t *testing.T) {
		pool := &redis.Pool{
			Dial:    newFakeRedis().dial,
			MaxIdle: 1,
		}
		defer pool.Close()

		testRepositoryScopedClearRevokesRepositoryMembership(t, pool)
	})

	t.Run("live", func(t *testing.T) {
		addr := redisAddr
		if addr == "" {
			// fallback to an environement variable
			addr = os.Getenv("TEST_REGISTRY_STORAGE_CACHE_REDIS_ADDR")
		}

		if addr == "" {
			// skip if still not set
			t.Skip("please set -test.registry.storage.cache.redis.addr to test repository scoped clear against redis")
		}

		pool := &redis.Pool{
			Dial: func() (redis.Conn, error) {
				return redis.Dial("tcp", addr)
			},
			MaxIdle:   1,
			MaxActive: 2,
			TestOnBorrow: func(c redis.Conn, t time.Time) error {
				_, err := c.Do("PING")
				return err
			},
		}
		defer pool.Close()

		// Clear the database
		conn := pool.Get()
		if _, err := conn.Do("FLUSHDB"); err != nil {
			t.Fatalf("unexpected error flushing redis db: %v", err)
		}
		conn.Close()

		testRepositoryScopedClearRevokesRepositoryMembership(t, pool)
	})
}

func testRepositoryScopedClearRevokesRepositoryMembership(t *testing.T, pool *redis.Pool) {
	ctx := context.Background()

	cache := &redisBlobDescriptorService{pool: pool}
	repoA := &repositoryScopedRedisBlobDescriptorService{repo: "foo/repo-a", upstream: cache}
	repoB := &repositoryScopedRedisBlobDescriptorService{repo: "foo/repo-b", upstream: cache}

	dgst := digest.FromString("stale-membership-regression")
	desc := distribution.Descriptor{
		Digest:    dgst,
		Size:      1337,
		MediaType: "application/vnd.oci.image.layer.v1.tar",
	}

	if err := repoA.SetDescriptor(ctx, dgst, desc); err != nil {
		t.Fatalf("unexpected error setting descriptor for repo a: %v", err)
	}
	if err := repoB.SetDescriptor(ctx, dgst, desc); err != nil {
		t.Fatalf("unexpected error setting descriptor for repo b: %v", err)
	}

	if _, err := repoA.Stat(ctx, dgst); err != nil {
		t.Fatalf("unexpected error statting descriptor for repo a before delete: %v", err)
	}

	if err := repoA.Clear(ctx, dgst); err != nil {
		t.Fatalf("unexpected error clearing descriptor for repo a: %v", err)
	}

	if _, err := repoA.Stat(ctx, dgst); err != distribution.ErrBlobUnknown {
		t.Fatalf("expected repo a stat after clear to return ErrBlobUnknown, got: %v", err)
	}

	// Simulate a peer repository repopulating the shared descriptor after a backend miss.
	if err := repoB.SetDescriptor(ctx, dgst, desc); err != nil {
		t.Fatalf("unexpected error warming descriptor for repo b: %v", err)
	}

	if _, err := repoB.Stat(ctx, dgst); err != nil {
		t.Fatalf("unexpected error statting descriptor for repo b after warm: %v", err)
	}
	if _, err := repoA.Stat(ctx, dgst); err != distribution.ErrBlobUnknown {
		t.Fatalf("expected repo a stat after peer warm to return ErrBlobUnknown, got: %v", err)
	}

	conn := pool.Get()
	defer conn.Close()

	member, err := redis.Bool(conn.Do("SISMEMBER", repoA.repositoryBlobSetKey(repoA.repo), dgst))
	if err != nil {
		t.Fatalf("unexpected error checking repo a membership: %v", err)
	}
	if member {
		t.Fatal("expected repo a membership to be removed during clear")
	}

	exists, err := redis.Int64(conn.Do("EXISTS", repoA.blobDescriptorHashKey(dgst)))
	if err != nil {
		t.Fatalf("unexpected error checking repo a descriptor hash: %v", err)
	}
	if exists != 0 {
		t.Fatal("expected repo a descriptor hash to be removed during clear")
	}
}

// fakeRedis is a minimal in-memory stand-in for a redis server. It implements
// only the commands used by the blob descriptor cache, so that the cache can
// be exercised without a live redis instance.
type fakeRedis struct {
	mu     sync.Mutex
	hashes map[string]map[string][]byte
	sets   map[string]map[string]struct{}
}

func newFakeRedis() *fakeRedis {
	return &fakeRedis{
		hashes: make(map[string]map[string][]byte),
		sets:   make(map[string]map[string]struct{}),
	}
}

func (fr *fakeRedis) dial() (redis.Conn, error) {
	return &fakeRedisConn{server: fr}, nil
}

type fakeRedisCommand struct {
	name string
	args []string
}

func newFakeRedisCommand(name string, args []interface{}) fakeRedisCommand {
	cmd := fakeRedisCommand{name: strings.ToUpper(name), args: make([]string, len(args))}
	for i, arg := range args {
		switch arg := arg.(type) {
		case []byte:
			cmd.args[i] = string(arg)
		case nil:
			cmd.args[i] = ""
		default:
			cmd.args[i] = fmt.Sprint(arg)
		}
	}
	return cmd
}

// minimum number of arguments accepted by each supported command.
var fakeRedisMinArgs = map[string]int{
	"FLUSHDB":   0,
	"PING":      0,
	"SADD":      2,
	"SREM":      2,
	"SISMEMBER": 2,
	"HSET":      3,
	"HMSET":     3,
	"HSETNX":    3,
	"HGET":      2,
	"HMGET":     2,
	"HDEL":      2,
	"DEL":       1,
	"EXISTS":    1,
}

// exec runs a single command against the fake server state. The caller must
// hold fr.mu.
func (fr *fakeRedis) exec(cmd fakeRedisCommand) interface{} {
	minArgs, ok := fakeRedisMinArgs[cmd.name]
	if !ok {
		return redis.Error(fmt.Sprintf("ERR unknown command '%s'", cmd.name))
	}
	if len(cmd.args) < minArgs {
		return redis.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(cmd.name)))
	}

	args := cmd.args
	switch cmd.name {
	case "FLUSHDB":
		fr.hashes = make(map[string]map[string][]byte)
		fr.sets = make(map[string]map[string]struct{})
		return "OK"
	case "PING":
		return "PONG"
	case "SADD":
		set, ok := fr.sets[args[0]]
		if !ok {
			set = make(map[string]struct{})
			fr.sets[args[0]] = set
		}
		var added int64
		for _, member := range args[1:] {
			if _, ok := set[member]; !ok {
				set[member] = struct{}{}
				added++
			}
		}
		return added
	case "SREM":
		set := fr.sets[args[0]]
		var removed int64
		for _, member := range args[1:] {
			if _, ok := set[member]; ok {
				delete(set, member)
				removed++
			}
		}
		if set != nil && len(set) == 0 {
			delete(fr.sets, args[0])
		}
		return removed
	case "SISMEMBER":
		if _, ok := fr.sets[args[0]][args[1]]; ok {
			return int64(1)
		}
		return int64(0)
	case "HSET", "HMSET":
		if (len(args)-1)%2 != 0 {
			return redis.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(cmd.name)))
		}
		hash, ok := fr.hashes[args[0]]
		if !ok {
			hash = make(map[string][]byte)
			fr.hashes[args[0]] = hash
		}
		var created int64
		for i := 1; i < len(args); i += 2 {
			if _, ok := hash[args[i]]; !ok {
				created++
			}
			hash[args[i]] = []byte(args[i+1])
		}
		if cmd.name == "HMSET" {
			return "OK"
		}
		return created
	case "HSETNX":
		hash, ok := fr.hashes[args[0]]
		if !ok {
			hash = make(map[string][]byte)
			fr.hashes[args[0]] = hash
		}
		if _, ok := hash[args[1]]; ok {
			return int64(0)
		}
		hash[args[1]] = []byte(args[2])
		return int64(1)
	case "HGET":
		if value, ok := fr.hashes[args[0]][args[1]]; ok {
			return value
		}
		return nil
	case "HMGET":
		values := make([]interface{}, len(args)-1)
		for i, field := range args[1:] {
			if value, ok := fr.hashes[args[0]][field]; ok {
				values[i] = value
			}
		}
		return values
	case "HDEL":
		hash := fr.hashes[args[0]]
		var removed int64
		for _, field := range args[1:] {
			if _, ok := hash[field]; ok {
				delete(hash, field)
				removed++
			}
		}
		if hash != nil && len(hash) == 0 {
			delete(fr.hashes, args[0])
		}
		return removed
	case "DEL", "EXISTS":
		var count int64
		for _, key := range args {
			_, isHash := fr.hashes[key]
			_, isSet := fr.sets[key]
			if isHash || isSet {
				count++
			}
			if cmd.name == "DEL" {
				delete(fr.hashes, key)
				delete(fr.sets, key)
			}
		}
		return count
	}

	return redis.Error(fmt.Sprintf("ERR unknown command '%s'", cmd.name))
}

// fakeRedisConn implements redis.Conn on top of fakeRedis, including
// pipelining (Send, Flush and Receive) and MULTI/EXEC transactions.
type fakeRedisConn struct {
	server  *fakeRedis
	pending []fakeRedisCommand
	replies []interface{}
	multi   bool
	queued  []fakeRedisCommand
}

func (c *fakeRedisConn) Close() error {
	return nil
}

func (c *fakeRedisConn) Err() error {
	return nil
}

func (c *fakeRedisConn) Send(commandName string, args ...interface{}) error {
	c.pending = append(c.pending, newFakeRedisCommand(commandName, args))
	return nil
}

func (c *fakeRedisConn) Flush() error {
	for _, cmd := range c.pending {
		c.replies = append(c.replies, c.process(cmd))
	}
	c.pending = nil
	return nil
}

func (c *fakeRedisConn) Receive() (interface{}, error) {
	c.Flush()
	if len(c.replies) == 0 {
		return nil, errors.New("fake redis: no pending replies")
	}

	reply := c.replies[0]
	c.replies = c.replies[1:]
	if err, ok := reply.(redis.Error); ok {
		return nil, err
	}
	return reply, nil
}

// Do mirrors the redigo connection semantics: pending commands are flushed
// and their replies consumed, the reply of the given command is returned and
// the first error reply, if any, is returned as the error.
func (c *fakeRedisConn) Do(commandName string, args ...interface{}) (interface{}, error) {
	if commandName != "" {
		c.Send(commandName, args...)
	}
	c.Flush()

	replies := c.replies
	c.replies = nil
	if commandName == "" {
		return nil, nil
	}

	var err error
	var reply interface{}
	for _, r := range replies {
		reply = r
		if e, ok := r.(redis.Error); ok && err == nil {
			err = e
		}
	}
	return reply, err
}

// process handles transaction control commands and either queues the command
// within a transaction or executes it immediately.
func (c *fakeRedisConn) process(cmd fakeRedisCommand) interface{} {
	switch cmd.name {
	case "MULTI":
		if c.multi {
			return redis.Error("ERR MULTI calls can not be nested")
		}
		c.multi = true
		return "OK"
	case "EXEC":
		if !c.multi {
			return redis.Error("ERR EXEC without MULTI")
		}
		queued := c.queued
		c.multi = false
		c.queued = nil

		c.server.mu.Lock()
		defer c.server.mu.Unlock()
		replies := make([]interface{}, len(queued))
		for i, q := range queued {
			replies[i] = c.server.exec(q)
		}
		return replies
	case "DISCARD":
		if !c.multi {
			return redis.Error("ERR DISCARD without MULTI")
		}
		c.multi = false
		c.queued = nil
		return "OK"
	}

	if c.multi {
		c.queued = append(c.queued, cmd)
		return "QUEUED"
	}

	c.server.mu.Lock()
	defer c.server.mu.Unlock()
	return c.server.exec(cmd)
}
