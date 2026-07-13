package pool

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"github.com/go-redis/redis/v8/internal/proto"
)

type trackingConn struct {
	net.Conn
	bytesWritten int64
}

func (c *trackingConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	atomic.AddInt64(&c.bytesWritten, int64(n))
	return n, err
}

type Conn struct {
	netConn net.Conn

	rd *proto.Reader
	wr *proto.Writer

	Inited    bool
	createdAt time.Time
	usedAt    atomic.Value

	pooled bool
}

func NewConn(netConn net.Conn) *Conn {
	tc := &trackingConn{Conn: netConn}
	cn := &Conn{
		netConn:   tc,
		createdAt: time.Now(),
	}
	cn.rd = proto.NewReader(tc)
	cn.wr = proto.NewWriter(tc)
	cn.SetUsedAt(time.Now())
	return cn
}

func (c *Conn) NetConn() net.Conn {
	return c.netConn
}

func (c *Conn) ResetBytesWritten() {
	if tc, ok := c.netConn.(*trackingConn); ok {
		atomic.StoreInt64(&tc.bytesWritten, 0)
	}
}

func (c *Conn) BytesWritten() int64 {
	if tc, ok := c.netConn.(*trackingConn); ok {
		return atomic.LoadInt64(&tc.bytesWritten)
	}
	return 0
}

func (c *Conn) SetUsedAt(tm time.Time) {
	c.usedAt.Store(tm)
}

func (c *Conn) UsedAt() time.Time {
	return c.usedAt.Load().(time.Time)
}

func (c *Conn) SetPooled(pooled bool) {
	c.pooled = pooled
}

func (c *Conn) IsPooled() bool {
	return c.pooled
}

func (c *Conn) Close() error {
	return c.netConn.Close()
}
