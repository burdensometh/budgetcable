package main

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	"budgetcable/internal/service"
)

type endpoint struct {
	listener net.Listener
	server   *http.Server
}

func openServer(address string, capacity, socketSend int, app *service.Service, admin bool, o options) (*endpoint, error) {
	n, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	listener := net.Listener(&limitedListener{
		Listener: n, slots: make(chan struct{}, capacity), stop: make(chan struct{}), socketSend: socketSend,
	})
	srv := &http.Server{
		ReadHeaderTimeout: 4 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    32 << 10,
	}
	if admin {
		srv.ReadTimeout = 5 * time.Second
		srv.WriteTimeout = 10 * time.Second
	} else {
		srv.ReadTimeout = 90 * time.Second
	}
	app.ConfigureServer(srv, admin)
	if o.cert != "" {
		pair, err := tls.LoadX509KeyPair(o.cert, o.key)
		if err != nil {
			listener.Close()
			return nil, err
		}
		allowed := &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{pair},
			NextProtos:   []string{"http/1.1"},
		}
		listener = tls.NewListener(listener, allowed)
	}
	return &endpoint{listener: listener, server: srv}, nil
}

func (e *endpoint) serve() error {
	err := e.server.Serve(e.listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (e *endpoint) shutdown(ctx context.Context) error {
	if err := e.server.Shutdown(ctx); err != nil {
		return errors.Join(err, e.server.Close())
	}
	return nil
}

type limitedListener struct {
	net.Listener
	slots      chan struct{}
	stop       chan struct{}
	stopOnce   sync.Once
	socketSend int
}

func (l *limitedListener) Accept() (net.Conn, error) {
	select {
	case <-l.stop:
		return nil, net.ErrClosed
	case l.slots <- struct{}{}:
	}
	c, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	if tcp, ok := c.(*net.TCPConn); ok && l.socketSend > 0 {
		if err := tcp.SetWriteBuffer(l.socketSend); err != nil {
			c.Close()
			<-l.slots
			return nil, err
		}
	}
	return &limitedConn{Conn: c, slots: l.slots}, nil
}

func (l *limitedListener) Close() error {
	l.stopOnce.Do(func() { close(l.stop) })
	return l.Listener.Close()
}

type limitedConn struct {
	net.Conn
	slots chan struct{}
	once  sync.Once
}

func (c *limitedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() { <-c.slots })
	return err
}
