package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"testing"

	"github.com/go-sql-driver/mysql"
)

type roleProbe struct {
	mysqlSession
	writable bool
	closed   bool
}

func (c *roleProbe) ResetSession(context.Context) error { return nil }
func (c *roleProbe) Close() error                       { c.closed = true; return nil }
func (c *roleProbe) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &roleRows{onlinePrimary: c.writable}, nil
}

type roleRows struct{ onlinePrimary bool }

func (r *roleRows) Columns() []string { return []string{"1"} }
func (r *roleRows) Close() error      { return nil }
func (r *roleRows) Next(v []driver.Value) error {
	if !r.onlinePrimary {
		return io.EOF
	}
	r.onlinePrimary = false
	v[0] = int64(1)
	return nil
}

type memberStub struct {
	driver.Connector
	db *roleProbe
}

func (m memberStub) Connect(context.Context) (driver.Conn, error) { return m.db, nil }

func TestMySQLPrimaryElection(t *testing.T) {
	old := &roleProbe{}
	leader := &roleProbe{writable: true}
	pool := &primaryConnector{members: []driver.Connector{memberStub{db: old}, memberStub{db: leader}}}
	ctx := t.Context()
	conn, err := pool.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if !old.closed || leader.closed || pool.preferred.Load() != 1 {
		t.Fatal("secondary was selected or left open")
	}
	if err := conn.(driver.SessionResetter).ResetSession(ctx); err != nil {
		t.Fatal(err)
	}
	leader.writable = false
	if err := conn.(driver.SessionResetter).ResetSession(ctx); !errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("demoted primary accepted: %v", err)
	}
	if _, err := pool.Connect(ctx); !errors.Is(err, errNotPrimary) {
		t.Fatalf("accepted a group without a primary: %v", err)
	}
}
func TestMySQLGroupConfiguration(t *testing.T) {
	cfg := mysql.NewConfig()
	t.Setenv("MYSQL_GROUP_MEMBERS", "")
	direct, err := mysqlConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := direct.(*primaryConnector); ok {
		t.Fatal("default configuration unexpectedly enabled discovery")
	}
	t.Setenv("MYSQL_GROUP_MEMBERS", "db:3306, missing-port")
	if _, err := mysqlConnector(cfg); err == nil {
		t.Fatal("accepted malformed group")
	}
	t.Setenv("MYSQL_GROUP_MEMBERS", "db:3306, db-2:3306, db-3:3306")
	group, err := mysqlConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(group.(*primaryConnector).members) != 3 || cfg.Addr != "" {
		t.Fatal("group misconfigured or caller's DSN modified")
	}
}
