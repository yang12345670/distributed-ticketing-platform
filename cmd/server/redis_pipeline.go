package main

import (
	"context"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Group independent requests into one Redis round trip under load. Redis
// still executes each Lua script atomically and returns a separate result
// to each caller. A canceled caller never aborts another user's command.
type redisPipeline struct {
	client *redis.Client
	window time.Duration
	mu     sync.Mutex
	open   *redisBatch
}

type redisBatch struct {
	calls []redisCall
	done  chan struct{}
}
type redisCall struct {
	ctx     context.Context
	command redis.Cmder
}

const maxRedisBatch = 64

func (h *redisPipeline) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *redisPipeline) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *redisPipeline) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "evalsha", "eval", "set":
		default:
			return next(ctx, cmd)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		h.mu.Lock()
		group := h.open
		if group == nil {
			group = &redisBatch{done: make(chan struct{}), calls: make([]redisCall, 0, 16)}
			h.open = group
			time.AfterFunc(h.window, func() {
				h.mu.Lock()
				if h.open != group {
					h.mu.Unlock()
					return
				}
				h.open = nil
				h.mu.Unlock()
				h.flush(group)
			})
		}
		group.calls = append(group.calls, redisCall{ctx, cmd})
		full := len(group.calls) == maxRedisBatch
		if full {
			h.open = nil
		}
		h.mu.Unlock()
		if full {
			h.flush(group)
		}
		// The client owns cmd again only after flush has stopped writing to it.
		<-group.done
		if err := ctx.Err(); err != nil {
			return err
		}
		return cmd.Err()
	}
}

func (h *redisPipeline) flush(group *redisBatch) {
	defer close(group.done)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	pipe := h.client.Pipeline()
	for _, call := range group.calls {
		if err := call.ctx.Err(); err != nil {
			call.command.SetErr(err)
			continue
		}
		if err := pipe.Process(ctx, call.command); err != nil {
			call.command.SetErr(err)
		}
	}
	// Exec returns the first error from the batch. The per-command errors
	// preserve NOSCRIPT fallback, conflicts and unrelated successful results.
	_, _ = pipe.Exec(ctx)
}
