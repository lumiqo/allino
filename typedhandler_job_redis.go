package allino

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type callRedisStrategy struct {
	server      *Server
	group       string
	consumer    string
	streamTypes map[string]*RedisStreamType
	streams     []string
}

type RedisStreamType struct {
	Stream string
	TTL    time.Duration

	mode     string
	inited   bool
	start    string // "0" : read from start, "$" : read after now
	ids      string // ">" : last, ids : start from ids
	listener func(ctx context.Context, reqid string, msg redis.XMessage) error
	current  string
	lastId   string
	total    int64
}

func (rw *GenericFunction[T, U, E]) call_stream(r *Runtime, input T, fromcall bool) (output U, err error) {
	var zeroU U
	if r.sessionRef != nil && !rw.options.Job.DetachedSession {
		return zeroU, errors.New("Redis stream jobs do not support sticky session inheritance; detach explicitly")
	}

	inJSON, err := json.Marshal(input)
	if err != nil {
		if !r.config.Log.Silent {
			r.logger.Error(
				"job input marshal error",
				zap.String("handler", rw.options.Name),
				zap.Error(err),
			)
		}
		return zeroU, ErrJobInputEncodeFailed
	}

	xaddid, err := r.server.Redis.XAdd(r.Context(), &redis.XAddArgs{
		Stream: r.config.JobConfig.RedisKeyPrefix + rw.options.Name,
		ID:     "*",
		Values: map[string]interface{}{
			"input":   string(inJSON),
			"version": handlerVersion(rw.options),
			"user":    streamJobUser(r.snapshotJobUser()),
		},
	}).Result()
	if err != nil {
		if !r.config.Log.Silent {
			r.logger.Error(
				"redis stream xadd error",
				zap.String("handler", rw.options.Name),
				zap.Error(err),
			)
		}
		return zeroU, FatalBackendError
	}

	return zeroU, NewJobPendingError(xaddid, "job fanout accepted")
}

func callRedisInit(s *Server, opt *Option) error {
	var rst *RedisStreamType
	switch opt.JobMode {
	case JOBMODE_FANOUT:
		rst = &RedisStreamType{
			Stream: s.Config.JobConfig.RedisKeyPrefix + opt.Name,
			start:  "$",
			ids:    ">",
		}

	case JOBMODE_REPLAY:
		fallthrough
	case JOBMODE_REPLAYALL:
		rst = &RedisStreamType{
			Stream: s.Config.JobConfig.RedisKeyPrefix + opt.Name,
			start:  "0",
			ids:    ">",
		}
	}

	if rst != nil {
		if s.Redis == nil {
			return fmt.Errorf("handler `%s` requires redis, but redis not initialized ", opt.Name)
		}

		if s.jobManager == nil {
			s.jobManager = newJobManager()
		}
		s.jobManager.Init(s)
		if s.callRedisStrategy == nil {
			s.callRedisStrategy = &callRedisStrategy{
				server:      s,
				group:       s.Config.JobConfig.RedisStreamGroupPrefix + s.ServerID(),
				consumer:    s.Config.JobConfig.RedisStreamConsumerPrefix + s.ServerID(),
				streamTypes: make(map[string]*RedisStreamType),
			}
		}

		// OnXGroupCreateMkStream calc init point from backup.
		if opt.Job.OnStreamInit != nil {
			var err error
			rst.start, err = opt.Job.OnStreamInit()
			if err != nil {
				return fmt.Errorf("stream init: %w", err)
			}
		}

		if rst.start == "" {
			rst.start = "$"
		}

		if opt.Job.StreamTTL != 0 {
			rst.TTL = opt.Job.StreamTTL
		}

		rst.mode = opt.JobMode
		rst.listener = func(ctx context.Context, reqid string, msg redis.XMessage) error {
			input := msg.Values["input"]
			version := msg.Values["version"]
			injson, ok := input.(string)
			if !ok {
				return ErrStreamInputDecodeFailed
			}
			r := NewRuntime(s, nil)
			defer r.do_defer()
			r.ctx = ctx
			r.cache.requestid = reqid
			r.cache.req_type = REQUEST_STREAM
			if raw, exists := msg.Values["user"]; exists {
				text, ok := raw.(string)
				if !ok {
					return ErrStreamInputDecodeFailed
				}
				var user *jobUser
				if err := json.Unmarshal([]byte(text), &user); err != nil {
					return ErrStreamInputDecodeFailed
				}
				r.restoreJobUser(user)
			}
			if opt.Job.Reauthorize != nil {
				if err := opt.Job.Reauthorize(r); err != nil {
					return err
				}
			}

			versionstr, ok := version.(string)
			if !ok {
				return ErrStreamInputDecodeFailed
			}

			if hasMajorOrMinorVersionDiff(versionstr, handlerVersion(opt)) {
				if opt.Job.OnInputUpgrade == nil {
					return ErrStreamInputDecodeFailed
				}
				updated, updatein := opt.Job.OnInputUpgrade(versionstr, time.Now(), []byte(injson))
				if !updated {
					return ErrStreamInputDecodeFailed
				}
				updatebuf, err := json.Marshal(updatein)
				if err != nil {
					return fmt.Errorf("stream input upgrade: %w", err)
				}
				injson = string(updatebuf)
				versionstr = handlerVersion(opt)
			}
			_, _, errjson, err := opt.invoker(r, encodeHandlerName(opt), versionstr, []byte(injson), false, nil)
			if err != nil {
				return err
			}
			if len(errjson) > 0 {
				return errors.New("stream handler returned an application error")
			}
			return ctx.Err()
		}

		s.callRedisStrategy.AddStream(rst)
	}

	return nil
}

func callRedisInitEnd(s *Server) error {
	if s.callRedisStrategy != nil {
		return s.callRedisStrategy.StartListen(s.appctx, s.forcectx)
	}
	return nil
}

func (c *callRedisStrategy) IsTarget(opt *Option) bool {
	switch opt.JobMode {
	case JOBMODE_FANOUT:
		return true
	case JOBMODE_REPLAY:
		return true
	case JOBMODE_REPLAYALL:
		return true
	}
	return false
}

func (c *callRedisStrategy) Received(ctx context.Context, stream string, msg redis.XMessage, finfn func()) error {
	st := c.streamTypes[stream]
	if st == nil || st.listener == nil {
		return fmt.Errorf("unknown stream: %s", stream)
	}
	result := make(chan error, 1)
	if !c.server.jobManager.Do(func() {
		err := st.listener(ctx, msg.ID, msg)
		if err == nil {
			err = ctx.Err()
		}
		if err == nil && finfn != nil {
			finfn()
		}
		result <- err
	}) {
		return context.Canceled
	}
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *callRedisStrategy) AddStream(streamtype *RedisStreamType) error {
	c.streamTypes[streamtype.Stream] = streamtype
	c.streams = makeStreams(c.streamTypes)
	return nil
}

func makeStreams(streamTypes map[string]*RedisStreamType) []string {
	keys := make([]string, 0, len(streamTypes))
	ids := make([]string, 0, len(streamTypes))
	for _, st := range streamTypes {
		keys = append(keys, st.Stream)
		ids = append(ids, st.ids)
	}
	return append(keys, ids...)
}

func (c *callRedisStrategy) StartListen(ctx context.Context, forcedone context.Context) (err error) {
	for _, st := range c.streamTypes {

		// まず現状を確認
		info, infoErr := c.server.Redis.XInfoStream(ctx, st.Stream).Result()
		if infoErr != nil && !strings.Contains(infoErr.Error(), "no such key") {
			return fmt.Errorf("stream info: %w", infoErr)
		}

		if info != nil && st.TTL != 0 {

			// TTL より古いデータを一括削除
			durAgo := time.Now().Add(-st.TTL).UnixMilli()
			thresholdID := fmt.Sprintf("%d-0", durAgo)
			trimmed, err := c.server.Redis.XTrimMinID(ctx, st.Stream, thresholdID).Result()
			if err != nil {
				return fmt.Errorf("failed to trim stream: %w", err)
			}

			if !c.server.Config.Log.Silent && trimmed > 0 {
				c.server.Logger.Info(
					"redis stream xtrim",
					zap.String("stream", st.Stream),
					zap.Int64("trimmed", trimmed),
					zap.Int64("total", st.total),
				)
			}

			info, infoErr = c.server.Redis.XInfoStream(ctx, st.Stream).Result()
			if infoErr != nil {
				return fmt.Errorf("stream info after trim: %w", infoErr)
			}
		}

		if info == nil {
			st.lastId = "0"
			st.total = 0
		} else {
			st.inited = true
			st.lastId = info.LastGeneratedID
			st.total = info.Length
		}
	}

	for _, st := range c.streamTypes {
		// 初期化状況のコマンドライン出力
		var processed int64 = 0
		processfn := func() {
			processed++

			// 1000件ごと
			if processed%1000 == 0 || processed == st.total {
				percent := float64(0)
				if st.total > 0 {
					percent = float64(processed) / float64(st.total) * 100
				}

				if !c.server.Config.Log.Silent {
					c.server.Logger.Info(
						"redis stream replay progress",
						zap.String("stream", st.Stream),
						zap.Int64("processed", processed),
						zap.Int64("total", st.total),
						zap.Float64("percent", percent),
					)
				}
			}
		}

		// 既にストリームがある場合には REPLAY を考える
		if st.inited {
			found := false
			infocons, infoErr := c.server.Redis.XInfoConsumers(ctx, st.Stream, c.group).Result()
			if infoErr != nil && !strings.Contains(infoErr.Error(), "NOGROUP") {
				return fmt.Errorf("stream consumers: %w", infoErr)
			}
			for _, infocon := range infocons {
				if infocon.Name == c.consumer {
					found = true
				}
			}

			switch st.mode {
			case JOBMODE_FANOUT:
				if !found {
					err = c.server.Redis.XGroupCreateMkStream(ctx, st.Stream, c.group, st.start).Err()
					if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
						return fmt.Errorf("failed to create group: %w", err)
					}
				}
			case JOBMODE_REPLAY:
				// JOBMODE_REPLAY の場合には、初回なら REPLAY する。
				if !found {
					err = c.replayUntilLastID(ctx, st.Stream, st.start, st.lastId, processfn)
					if err != nil {
						return fmt.Errorf("failed to replay group: %w", err)
					}

					err = c.server.Redis.XGroupCreateMkStream(ctx, st.Stream, c.group, st.lastId).Err()
					if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
						return fmt.Errorf("failed to create group: %w", err)
					}
				}
			case JOBMODE_REPLAYALL:
				// JOBMODE_REPLAYALL の場合には、毎回 REPLAY する。
				err = c.replayUntilLastID(ctx, st.Stream, st.start, st.lastId, processfn)
				if err != nil {
					return fmt.Errorf("failed to replay group: %w", err)
				}

				err := c.server.Redis.XGroupDestroy(ctx, st.Stream, c.group).Err()
				if err != nil {
					return fmt.Errorf("failed to destroy group: %w", err)
				}
				err = c.server.Redis.XGroupCreateMkStream(
					ctx,
					st.Stream,
					c.group,
					st.lastId).Err()
				if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
					return fmt.Errorf("failed to create group: %w", err)
				}

			}

		} else {
			// ストリームがない場合には作る
			err = c.server.Redis.XGroupCreateMkStream(ctx, st.Stream, c.group, st.start).Err()
			if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
				return fmt.Errorf("failed to create group: %w", err)
			}
		}

		if !c.server.Config.Log.Silent {
			c.server.Logger.Info(
				"redis stream inited",
				zap.String("stream", st.Stream),
				zap.String("group", c.group),
				zap.Int64("total", st.total),
			)
		}
	}

	go func() {
		// The group and consumer are stable per ServerID. Recover this consumer's
		// PEL on restart and after handler/ACK failures. Advance past poison messages
		// so they cannot starve other pending entries or new deliveries.
		cursors := make(map[string]string)
		var nextPending time.Time
		deliver := func(stream string, msg redis.XMessage) {
			err := c.Received(ctx, stream, msg, nil)
			if err == nil {
				err = c.server.Redis.XAck(forcedone, stream, c.group, msg.ID).Err()
			}
			if err != nil && !c.server.Config.Log.Silent {
				c.server.Logger.Error("redis stream delivery failed; message remains pending",
					zap.String("stream", stream), zap.String("id", msg.ID), zap.Error(err))
			}
		}
		for ctx.Err() == nil {
			if !time.Now().Before(nextPending) {
				nextPending = time.Now().Add(time.Second)
				for stream := range c.streamTypes {
					cursor := cursors[stream]
					if cursor == "" {
						cursor = "0"
					}
					pending, err := c.server.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{
						Group: c.group, Consumer: c.consumer, Streams: []string{stream, cursor}, Count: 100, Block: -1,
					}).Result()
					if err != nil && err != redis.Nil {
						if !c.server.Config.Log.Silent {
							c.server.Logger.Error("redis stream pending read failed", zap.Error(err))
						}
						continue
					}
					cursors[stream] = "0"
					for _, batch := range pending {
						for _, msg := range batch.Messages {
							cursors[stream] = msg.ID
							// Redis can retain PEL entries whose payload was removed by TTL.
							if len(msg.Values) == 0 {
								if err := c.server.Redis.XAck(forcedone, stream, c.group, msg.ID).Err(); err != nil && !c.server.Config.Log.Silent {
									c.server.Logger.Error("redis stream deleted entry ACK failed", zap.Error(err))
								}
								continue
							}
							deliver(stream, msg)
						}
					}
				}
			}
			res, err := c.server.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group: c.group, Consumer: c.consumer, Streams: c.streams, Count: 1, Block: time.Second,
			}).Result()
			if err != nil && err != redis.Nil {
				if !c.server.Config.Log.Silent && ctx.Err() == nil {
					c.server.Logger.Error("redis stream read failed", zap.Error(err))
				}
				if !waitJobContext(ctx, time.Second) {
					return
				}
				continue
			}
			for _, batch := range res {
				for _, msg := range batch.Messages {
					deliver(batch.Stream, msg)
				}
			}
		}
	}()
	return nil
}

func (c *callRedisStrategy) replayUntilLastID(
	ctx context.Context,
	stream string,
	startId string,
	lastId string,
	fn func(),
) error {
	// 空stream
	if lastId == "0" || lastId == "" {
		return nil
	}
	if startId == "$" || startId == "" {
		return nil
	}

	current := startId
	for {
		// Bound the snapshot even when the original last entry has been trimmed.
		messages, err := c.server.Redis.XRangeN(ctx, stream, "("+current, lastId, 100).Result()
		if err != nil {
			return fmt.Errorf("redis stream replay: %w", err)
		}
		if len(messages) == 0 {
			return nil
		}
		for _, msg := range messages {
			if err := c.Received(ctx, stream, msg, nil); err != nil {
				return err
			}
			if fn != nil {
				fn()
			}
			current = msg.ID
		}
	}
}

func streamJobUser(user *jobUser) string {
	data, _ := json.Marshal(user)
	return string(data)
}
