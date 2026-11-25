package service

import (
	"net"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"
)

type connection struct {
	ID          string    `json:"id"`
	Peer        string    `json:"peer"`
	Local       string    `json:"local"`
	Opened      time.Time `json:"opened"`
	LastChanged time.Time `json:"last_changed"`
	State       string    `json:"state"`
	Requests    uint64    `json:"requests"`
}

type connectionTotals struct {
	Opened   uint64 `json:"opened"`
	Closed   uint64 `json:"closed"`
	Hijacked uint64 `json:"hijacked"`
	Active   int    `json:"active"`
	Idle     int    `json:"idle"`
	New      int    `json:"new"`
}

type connections struct {
	mu       sync.RWMutex
	instance string
	next     uint64
	closed   uint64
	hijacked uint64
	known    map[net.Conn]connection
}

func newConnections(instance string) *connections {
	return &connections{instance: instance, known: make(map[net.Conn]connection)}
}

func (c *connections) open(conn net.Conn) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next++
	id := c.instance + "-c" + strconv.FormatUint(c.next, 36)
	now := time.Now().UTC()
	c.known[conn] = connection{
		ID:          id,
		Peer:        conn.RemoteAddr().String(),
		Local:       conn.LocalAddr().String(),
		Opened:      now,
		LastChanged: now,
		State:       http.StateNew.String(),
	}
	return id
}

func (c *connections) change(conn net.Conn, state http.ConnState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	found, ok := c.known[conn]
	if !ok {
		return
	}
	switch state {
	case http.StateClosed:
		c.closed++
		delete(c.known, conn)
	case http.StateHijacked:
		c.hijacked++
		delete(c.known, conn)
	default:
		if state == http.StateActive && found.State != state.String() {
			found.Requests++
		}
		found.State = state.String()
		found.LastChanged = time.Now().UTC()
		c.known[conn] = found
	}
}

func (c *connections) snapshot(include bool) (connectionTotals, []connection) {
	c.mu.RLock()
	counts := connectionTotals{Opened: c.next, Closed: c.closed, Hijacked: c.hijacked}
	var rows []connection
	if include {
		rows = make([]connection, 0, len(c.known))
	}
	for _, v := range c.known {
		switch v.State {
		case "new":
			counts.New++
		case "active":
			counts.Active++
		case "idle":
			counts.Idle++
		}
		if include {
			rows = append(rows, v)
		}
	}
	c.mu.RUnlock()
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Opened.Equal(rows[j].Opened) {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Opened.Before(rows[j].Opened)
	})
	return counts, rows
}
