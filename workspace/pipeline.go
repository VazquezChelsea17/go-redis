package redis

import (
	"context"
	"net"
	"strings"

	"github.com/go-redis/redis/v8/internal/pool"
)

var nonIdempotentCmds = map[string]bool{
	"incr":         true,
	"decr":         true,
	"incrby":       true,
	"decrby":       true,
	"lpush":        true,
	"rpush":        true,
	"lpushx":       true,
	"rpushx":       true,
	"append":       true,
	"hincrby":      true,
	"hincrbyfloat": true,
}

func hasNonIdempotentCmd(cmds []Cmder) bool {
	for _, cmd := range cmds {
		name := strings.ToLower(cmd.Name())
		if nonIdempotentCmds[name] {
			return true
		}
	}
	return false
}

func (c *Client) _processPipeline(ctx context.Context, cmds []Cmder) error {
	return c.withConn(ctx, func(ctx context.Context, cn *pool.Conn) error {
		cn.ResetBytesWritten()
		return c.txPipelineWriteMulti(ctx, cn, cmds)
	}, func(ctx context.Context, cn *pool.Conn) error {
		return c.txPipelineReadMulti(ctx, cn, cmds)
	}, cmds)
}

func (c *Client) withConn(
	ctx context.Context,
	write func(context.Context, *pool.Conn) error,
	read func(context.Context, *pool.Conn) error,
	cmds []Cmder,
) error {
	var lastErr error
	for attempt := 0; attempt <= c.opt.MaxRetries; attempt++ {
		if attempt > 0 {
			if err := c.retryBackoff(ctx, attempt); err != nil {
				return err
			}
		}

		cn, err := c.getConn(ctx)
		if err != nil {
			lastErr = err
			continue
		}

		err = write(ctx, cn)
		if err != nil {
			c.releaseConn(ctx, cn, err)
			lastErr = err
			if isBadConn(err, true) {
				if cn.BytesWritten() > 0 && hasNonIdempotentCmd(cmds) {
					return err
				}
				continue
			}
			return err
		}

		err = read(ctx, cn)
		c.releaseConn(ctx, cn, err)
		if err != nil {
			lastErr = err
			if isBadConn(err, true) {
				if cn.BytesWritten() > 0 && hasNonIdempotentCmd(cmds) {
					return err
				}
				continue
			}
			return err
		}

		return nil
	}
	return lastErr
}
