package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
)

// The default deployment uses a direct Redis connection. With Sentinel the
// client follows the writable primary and discards stale pooled connections.
func redisClient() *redis.Client {
	password := os.Getenv("REDIS_PASSWORD")
	if seeds := os.Getenv("REDIS_SENTINELS"); seeds != "" {
		return redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:       setting("REDIS_MASTER_NAME", "soundstage"),
			SentinelAddrs:    endpoints(seeds),
			SentinelPassword: os.Getenv("REDIS_SENTINEL_PASSWORD"),
			Password:         password, ContextTimeoutEnabled: true,
			DialTimeout: time.Second,
		})
	}
	return redis.NewClient(&redis.Options{Addr: setting("REDIS_ADDR", "127.0.0.1:6379"), Password: password, ContextTimeoutEnabled: true})
}

func endpoints(csv string) []string {
	list := strings.Split(csv, ",")
	for i := range list {
		list[i] = strings.TrimSpace(list[i])
	}
	return list
}

// Enable role discovery only for a single-primary Group Replication cluster.
// GR handles election and fencing. No client ever promotes a server or
// replays a transaction after a lost commit response.
func mysqlConnector(cfg *mysql.Config) (driver.Connector, error) {
	hosts := os.Getenv("MYSQL_GROUP_MEMBERS")
	if hosts == "" {
		return mysql.NewConnector(cfg)
	}
	pool := &primaryConnector{}
	for _, addr := range endpoints(hosts) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil || host == "" || port == "" {
			return nil, fmt.Errorf("invalid MySQL group member %q", addr)
		}
		member := cfg.Clone()
		member.Net, member.Addr = "tcp", addr
		conn, err := mysql.NewConnector(member)
		if err != nil {
			return nil, err
		}
		pool.members = append(pool.members, conn)
	}
	return pool, nil
}

type primaryConnector struct {
	members   []driver.Connector
	preferred atomic.Uint32
}

func (p *primaryConnector) Driver() driver.Driver { return p.members[0].Driver() }

func (p *primaryConnector) Connect(ctx context.Context) (driver.Conn, error) {
	start := int(p.preferred.Load())
	var cause error
	for i := range p.members {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		index := (start + i) % len(p.members)
		probe, cancel := context.WithTimeout(ctx, time.Second)
		conn, err := p.members[index].Connect(probe)
		if err == nil {
			mysqlConn, ok := conn.(mysqlSession)
			if !ok {
				cancel()
				conn.Close()
				return nil, errors.New("unsupported MySQL driver connection")
			}
			err = checkPrimary(probe, mysqlConn)
			if err == nil {
				cancel()
				p.preferred.Store(uint32(index))
				return &primaryConn{mysqlConn}, nil
			}
			conn.Close()
		}
		cancel()
		cause = err
	}
	return nil, fmt.Errorf("no writable MySQL group primary: %w", cause)
}

// Preserve the optional driver interfaces used by database/sql, including
// cancellation, isolation levels, parameter interpolation and validation.
type mysqlSession interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.QueryerContext
	driver.ExecerContext
	driver.NamedValueChecker
	driver.Pinger
	driver.SessionResetter
	driver.Validator
}

type primaryConn struct{ mysqlSession }

// A pooled socket can survive an election. Before lending it again, check
// the member's current role. Returning ErrBadConn here is safe because the
// caller's statement has not been sent.
func (c *primaryConn) ResetSession(ctx context.Context) error {
	if err := c.mysqlSession.ResetSession(ctx); err != nil {
		return driver.ErrBadConn
	}
	if err := checkPrimary(ctx, c); err != nil {
		return driver.ErrBadConn
	}
	return nil
}

var errNotPrimary = errors.New("member is not the online writable primary")

func checkPrimary(ctx context.Context, c driver.QueryerContext) error {
	rows, err := c.QueryContext(ctx, `SELECT 1 FROM performance_schema.replication_group_members
 WHERE MEMBER_ID=@@server_uuid AND MEMBER_STATE='ONLINE' AND MEMBER_ROLE='PRIMARY'
 AND @@GLOBAL.read_only=0 AND @@GLOBAL.super_read_only=0`, nil)
	if err != nil {
		return err
	}
	defer rows.Close()
	if err := rows.Next(make([]driver.Value, 1)); err != nil {
		return errNotPrimary
	}
	return nil
}
