package main

import (
	"errors"

	"baseDB/client"
	"baseDB/internal/engine"
	"baseDB/internal/protocol"
	"baseDB/internal/server"
)

// backend runs commands on one database, whichever way the app reaches it.
// Every panel goes through it, so they work the same on a local folder and
// on a server.
type backend interface {
	// Exec runs one command (name and arguments, as the terminal splits
	// them). An ERR answer is a response, not an error; the error is for a
	// broken connection.
	Exec(args ...string) (protocol.Response, error)
	Close() error
}

// local is a database folder the app opens itself (like basedb -dir). It
// uses the same command layer as the terminal program and the server
// (server.Session), so the answers are exactly theirs.
type local struct {
	db   *engine.DB
	sess *server.Session
}

func openLocal(dir string) (*local, error) {
	db, err := engine.Open(dir, engine.Options{})
	if err != nil {
		return nil, err
	}
	return &local{db: db, sess: server.NewSession(db, dir)}, nil
}

// session returns another Session on the same database: the console keeps
// its own, so a transaction it opens does not capture the data browser.
func (l *local) session(dir string) *server.Session { return server.NewSession(l.db, dir) }

func (l *local) Exec(args ...string) (protocol.Response, error) {
	return l.sess.Exec(args), nil
}

func (l *local) Close() error {
	l.sess.Close()
	return l.db.Close()
}

// sessionBackend runs commands on its own Session of a local database.
type sessionBackend struct{ sess *server.Session }

func (s *sessionBackend) Exec(args ...string) (protocol.Response, error) {
	return s.sess.Exec(args), nil
}
func (s *sessionBackend) Close() error { s.sess.Close(); return nil }

// remote is a server (or one node of a cluster) reached over TCP.
type remote struct {
	addr string
	c    *client.Client
}

func dialRemote(addr string) (*remote, error) {
	c, err := client.Dial(addr)
	if err != nil {
		return nil, err
	}
	if err := c.Ping(); err != nil {
		c.Close()
		return nil, err
	}
	return &remote{addr: addr, c: c}, nil
}

func (r *remote) Exec(args ...string) (protocol.Response, error) {
	if r.c == nil {
		return protocol.Response{}, errors.New("not connected")
	}
	return r.c.Do(args...)
}

func (r *remote) Close() error {
	if r.c == nil {
		return nil
	}
	return r.c.Close()
}
