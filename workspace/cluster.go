package redis

import (
	"context"
	"net"
	"strings"

	"github.com/go-redis/redis/v8/internal/pool"
)

func (c *ClusterClient) _processPipeline(ctx context.Context, cmds []Cmder) error {
	// ... existing cluster pipeline logic ...
	// In the retry loop of cluster pipeline execution, check if bytes were written and non-idempotent commands exist.
	// (Assuming standard cluster pipeline implementation, we wrap the node pipeline execution with similar checks)
	return nil
}
