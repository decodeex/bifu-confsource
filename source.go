package confsource

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-kratos/kratos/v2/config"
	"github.com/go-kratos/kratos/v2/log"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const configFormat = "yaml"

// Source 基于 etcd 的 Kratos 配置源：精确 key 读取与 Watch、本地快照、降级启动、串行提交。
// 它不解析配置内容，${VAR} 展开与结构校验由调用方通过 Validator 注入。
// 一套 etcd 只有一个环境的数据，key 只按服务名拼，服务连哪套 etcd 由部署决定。
type Source struct {
	opts      options
	configKey string
	metaKey   string
	client    *clientv3.Client
	snap      *snapshotStore
	metrics   *metrics
	log       *log.Helper

	// committed 已通过校验并写入快照的最新 revision；快照与 meta 不配对时为 0
	committed atomic.Int64
	// committedHash 内存里正在生效那版配置的内容哈希，resync 时用来核对 etcd 内容是否与内存一致
	committedHash atomic.Value
	// cursor 监听游标：最近一次从 etcd 看到的集群 revision，下次 Watch 从 cursor+1 开始。
	// 严格按 clientv3 的 nextRev 规则推进（事件取最后一个事件的 ModRevision，进度通知取响应头），与 committed 分开
	cursor   atomic.Int64
	degraded atomic.Bool

	ctx       context.Context
	cancel    context.CancelFunc
	watchOnce sync.Once
}

// New 创建配置源，endpoints 与 service 缺一不可
func New(opts ...Option) (*Source, error) {
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}
	if len(o.endpoints) == 0 {
		return nil, errors.New("confsource: endpoints required")
	}
	if o.service == "" {
		return nil, errors.New("confsource: service required")
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   o.endpoints,
		DialTimeout: o.timeout,
		TLS:         o.tls,
		Username:    o.username,
		Password:    o.password,
		// 连接层心跳：静默断连（连接还在、字节不通）只能靠它发现，判死后 clientv3 自己重连并续订 Watch。
		// 只在有活动流的连接上 ping：etcd 服务端拒绝无流 ping，多节点时 round_robin 维持的空闲连接
		// 会被 too_many_pings 踢掉，且每踢一次 gRPC 就把整个连接池的心跳间隔翻倍
		DialKeepAliveTime:    o.keepAliveTime,
		DialKeepAliveTimeout: o.keepAliveTimeout,
		PermitWithoutStream:  false,
	})
	if err != nil {
		return nil, fmt.Errorf("confsource: etcd client: %w", err)
	}
	m, err := newMetrics(o.registerer, o.service)
	if err != nil {
		client.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Source{
		opts:      o,
		configKey: fmt.Sprintf("/config/%s.yaml", o.service),
		metaKey:   fmt.Sprintf("/meta/%s", o.service),
		client:    client,
		snap:      newSnapshotStore(o.snapshotDir, o.service),
		metrics:   m,
		log:       log.NewHelper(log.With(o.logger, "module", "confsource", "service", o.service)),
		ctx:       ctx,
		cancel:    cancel,
	}, nil
}

// Load 首次加载：优先 etcd，etcd 不可达时用本地快照降级启动，两者都不可用返回 ErrNoConfig。
// etcd 可达但 key 不存在说明配置从未发布，不用快照顶替。
// 快照必须通过完整性校验（yaml 可读、.meta 可解析、hash 配对）才算存在，没通过的内容不会进 Validator / OnCommit。
func (s *Source) Load() ([]*config.KeyValue, error) {
	start := time.Now()
	defer func() { s.metrics.loadDuration.Observe(time.Since(start).Seconds()) }()
	raw, rev, header, publishID, err := s.fetch(s.ctx)
	if err == nil {
		if err := s.commit(rev, raw, publishID); err != nil {
			return nil, err
		}
		s.cursor.Store(header)
		s.setDegraded(false)
		return s.keyValues(raw), nil
	}
	if errors.Is(err, ErrNoConfig) {
		return nil, err
	}

	s.log.Warnf("etcd unavailable, starting from snapshot: %v", err)
	snapRaw, snapRev, snapErr := s.snap.read()
	if snapErr != nil {
		s.metrics.countSnapshotFailure("read")
		return nil, fmt.Errorf("%w (etcd: %v; snapshot: %v)", ErrNoConfig, err, snapErr)
	}
	if s.opts.validator != nil {
		if verr := s.opts.validator(snapRev, snapRaw); verr != nil {
			s.metrics.countCommitFailure("validator")
			return nil, fmt.Errorf("confsource: snapshot rejected: %w", verr)
		}
	}
	if cerr := s.runOnCommit(snapRev, snapRaw); cerr != nil {
		s.metrics.countCommitFailure("oncommit")
		return nil, fmt.Errorf("confsource: snapshot apply failed: %w", cerr)
	}
	s.committed.Store(snapRev)
	s.committedHash.Store(contentHash(snapRaw))
	s.metrics.loadedRevision.Set(float64(snapRev))
	s.metrics.setContentHash(contentHash(snapRaw))
	s.setDegraded(true)
	return s.keyValues(snapRaw), nil
}

// Watch 启动串行事件循环并返回 Kratos Watcher，每个 Source 只能启动一次
func (s *Source) Watch() (config.Watcher, error) {
	var w *watcher
	s.watchOnce.Do(func() { w = newWatcher(s) })
	if w == nil {
		return nil, ErrWatchStarted
	}
	return w, nil
}

// Degraded 是否运行在未与 etcd 对齐的快照上
func (s *Source) Degraded() bool { return s.degraded.Load() }

// Revision 当前内存配置对应的 etcd ModRevision，快照不配对时为 0
func (s *Source) Revision() int64 { return s.committed.Load() }

// Close 停止 Watch 并关闭 etcd 连接
func (s *Source) Close() error {
	s.cancel()
	return s.client.Close()
}

// fetch 在同一事务里读配置与 meta，保证两者来自同一 revision；header 是响应头里的集群 revision，给监听游标用
func (s *Source) fetch(ctx context.Context) (raw []byte, rev, header int64, publishID string, err error) {
	ctx, cancel := context.WithTimeout(ctx, s.opts.timeout)
	defer cancel()
	resp, err := s.client.Txn(ctx).Then(clientv3.OpGet(s.configKey), clientv3.OpGet(s.metaKey)).Commit()
	if err != nil {
		return nil, 0, 0, "", err
	}
	cfg := resp.Responses[0].GetResponseRange()
	if len(cfg.Kvs) == 0 {
		return nil, 0, 0, "", fmt.Errorf("%w: key %s not found", ErrNoConfig, s.configKey)
	}
	s.metrics.markSync()
	kv := cfg.Kvs[0]
	return kv.Value, kv.ModRevision, resp.Header.Revision, publishIDFrom(resp.Responses[1].GetResponseRange()), nil
}

// publishIDAt 取某个 revision 时 meta 里的 publish_id；拿不到返回空，不影响加载
func (s *Source) publishIDAt(rev int64) string {
	ctx, cancel := context.WithTimeout(s.ctx, s.opts.timeout)
	defer cancel()
	resp, err := s.client.Get(ctx, s.metaKey, clientv3.WithRev(rev))
	if err != nil {
		s.metrics.countMetaLookupFailure(err)
		return ""
	}
	return publishIDFrom((*pb.RangeResponse)(resp))
}

func publishIDFrom(r *pb.RangeResponse) string {
	if r == nil || len(r.Kvs) == 0 {
		return ""
	}
	var meta struct {
		PublishID string `json:"publish_id"`
	}
	if json.Unmarshal(r.Kvs[0].Value, &meta) != nil {
		return ""
	}
	return meta.PublishID
}

// commit 按固定顺序提交一个版本：Validator → OnCommit（加载器 Store）→ 写快照 → 推进 revision 与指标。
// 校验或加载失败时什么都不动，内存、快照、指标一起停在上一版；
// 快照写失败只记日志，etcd 才是主路径，不能因为节点磁盘问题拒绝一份已经加载成功的配置。
func (s *Source) commit(rev int64, raw []byte, publishID string) error {
	if s.opts.validator != nil {
		if err := s.opts.validator(rev, raw); err != nil {
			s.metrics.countCommitFailure("validator")
			return fmt.Errorf("confsource: revision %d rejected: %w", rev, err)
		}
	}
	if err := s.runOnCommit(rev, raw); err != nil {
		s.metrics.countCommitFailure("oncommit")
		return fmt.Errorf("confsource: revision %d apply failed: %w", rev, err)
	}
	if err := s.snap.write(raw, snapshotMeta{ModRevision: rev, PublishID: publishID, SavedAt: time.Now()}); err != nil {
		s.metrics.countSnapshotFailure("write")
		s.log.Errorf("write snapshot failed: %v", err)
	}
	hash := contentHash(raw)
	s.committed.Store(rev)
	s.committedHash.Store(hash)
	s.metrics.loadedRevision.Set(float64(rev))
	s.metrics.setContentHash(hash)
	return nil
}

// sameAsCommitted 内容哈希是否与内存里正在生效的版本一致
func (s *Source) sameAsCommitted(raw []byte) bool {
	h, _ := s.committedHash.Load().(string)
	return h != "" && h == contentHash(raw)
}

// runOnCommit 调用提交回调，panic 一律按返回错误处理，事件循环不能因为加载器的 bug 停掉
func (s *Source) runOnCommit(rev int64, raw []byte) (err error) {
	if s.opts.onCommit == nil {
		return nil
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("on-commit panic: %v", r)
		}
	}()
	return s.opts.onCommit(rev, raw)
}

func (s *Source) keyValues(raw []byte) []*config.KeyValue {
	return []*config.KeyValue{{Key: s.configKey, Value: raw, Format: configFormat}}
}

func (s *Source) setDegraded(v bool) {
	s.degraded.Store(v)
	if v {
		s.metrics.degraded.Set(1)
	} else {
		s.metrics.degraded.Set(0)
	}
}
