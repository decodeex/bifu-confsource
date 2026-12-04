package confsource_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v2/config"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc/grpclog"

	"github.com/decodeex/bifu-confsource"
)

const testService = "content"

// testingT 测试辅助函数需要的 *testing.T 子集
type testingT interface {
	Helper()
	TempDir() string
	Cleanup(func())
	Fatal(args ...any)
	Fatalf(format string, args ...any)
	Errorf(format string, args ...any)
	FailNow()
	Failed() bool
	Log(args ...any)
}

// testEnv 一个内嵌 etcd 加上 confsource 需要的全部外围：快照目录、指标注册器、日志缓冲
type testEnv struct {
	t          testingT
	dataDir    string
	clientPort int
	peerPort   int
	etcd       *embed.Etcd
	cli        *clientv3.Client
	snapshots  string
	registry   *prometheus.Registry
	logs       *logBuffer
	// progressNotify 服务端进度通知间隔，0 用 etcd 默认（10 min，测试里等于不发）
	progressNotify time.Duration
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	env := &testEnv{
		t:          t,
		dataDir:    t.TempDir(),
		clientPort: freePort(t),
		peerPort:   freePort(t),
		snapshots:  t.TempDir(),
		registry:   prometheus.NewRegistry(),
		logs:       &logBuffer{},
	}
	env.start()
	t.Cleanup(env.stop)
	env.dumpLogsOnFailure()
	return env
}

// dumpLogsOnFailure 用例失败时把 confsource 的日志整段打出来，省得每条断言都带日志
func (e *testEnv) dumpLogsOnFailure() {
	e.t.Cleanup(func() {
		if e.t.Failed() {
			e.t.Log("confsource logs:\n" + e.logs.String())
		}
	})
}

func (e *testEnv) endpoint() string {
	return fmt.Sprintf("http://127.0.0.1:%d", e.clientPort)
}

// options confsource 的基础选项，退避调短让重连测试跑得快
func (e *testEnv) options(extra ...confsource.Option) []confsource.Option {
	opts := []confsource.Option{
		confsource.WithEndpoints(e.endpoint()),
		confsource.WithService(testService),
		confsource.WithSnapshotDir(e.snapshots),
		confsource.WithRegisterer(e.registry),
		confsource.WithLogger(log.NewStdLogger(e.logs)),
		confsource.WithTimeout(2 * time.Second),
		confsource.WithBackoff(100*time.Millisecond, 500*time.Millisecond),
	}
	return append(opts, extra...)
}

func (e *testEnv) start() {
	e.t.Helper()
	cfg := embed.NewConfig()
	cfg.Name = "confsource-test"
	cfg.Dir = e.dataDir
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = []url.URL{mustURL(e.t, e.endpoint())}
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.ListenPeerUrls = []url.URL{mustURL(e.t, fmt.Sprintf("http://127.0.0.1:%d", e.peerPort))}
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)
	cfg.ExperimentalWatchProgressNotifyInterval = e.progressNotify

	etcd, err := embed.StartEtcd(cfg)
	require.NoError(e.t, err)
	select {
	case <-etcd.Server.ReadyNotify():
	case <-time.After(20 * time.Second):
		etcd.Close()
		e.t.Fatal("embedded etcd did not become ready")
	}
	e.etcd = etcd

	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{e.endpoint()}, DialTimeout: 2 * time.Second})
	require.NoError(e.t, err)
	e.cli = cli
}

// restartFresh 换一个空数据目录重启：模拟从很早的备份恢复，集群 revision 倒退到 1
func (e *testEnv) restartFresh() {
	e.t.Helper()
	e.stop()
	e.dataDir = e.t.TempDir()
	e.start()
}

// bumpRevision 往无关 key 写 n 次，只抬集群 revision，不动配置 key 的 ModRevision
func (e *testEnv) bumpRevision(n int) int64 {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var last int64
	for i := 0; i < n; i++ {
		resp, err := e.cli.Put(ctx, "/other/noise", fmt.Sprint(i))
		require.NoError(e.t, err)
		last = resp.Header.Revision
	}
	return last
}

func (e *testEnv) logCount(substr string) int {
	return strings.Count(e.logs.String(), substr)
}

// stop 关闭 etcd 与测试客户端，重复调用安全；embed.Etcd.Close 本身不能调两次
func (e *testEnv) stop() {
	if e.etcd == nil {
		return
	}
	e.cli.Close()
	e.etcd.Close()
	e.etcd = nil
}

// restart 用同一数据目录和端口重新拉起，模拟 etcd 故障恢复
func (e *testEnv) restart() {
	e.t.Helper()
	e.stop()
	e.start()
}

// publish 模拟平台发布：配置与 meta 同一事务写入，返回该次写入的 revision
func (e *testEnv) publish(yaml, publishID string) int64 {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := e.cli.Txn(ctx).Then(
		clientv3.OpPut("/config/"+testService+".yaml", yaml),
		clientv3.OpPut("/meta/"+testService, fmt.Sprintf(`{"publish_id":%q}`, publishID)),
	).Commit()
	require.NoError(e.t, err)
	return resp.Header.Revision
}

func (e *testEnv) deleteConfig() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := e.cli.Delete(ctx, "/config/"+testService+".yaml")
	require.NoError(e.t, err)
}

func (e *testEnv) compact(rev int64) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := e.cli.Compact(ctx, rev)
	require.NoError(e.t, err)
}

func (e *testEnv) snapshot() string {
	data, err := os.ReadFile(filepath.Join(e.snapshots, testService+".yaml"))
	if err != nil {
		return ""
	}
	return string(data)
}

// metric 按标签取一条序列的值；没有这条序列返回 ok=false。gauge 取 gauge 值，counter 取计数，histogram 取样本数
func (e *testEnv) metric(name string, labels map[string]string) (value float64, ok bool) {
	e.t.Helper()
	families, err := e.registry.Gather()
	require.NoError(e.t, err)
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
	next:
		for _, m := range f.GetMetric() {
			for k, v := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
					}
				}
				if !found {
					continue next
				}
			}
			switch {
			case m.GetGauge() != nil:
				return m.GetGauge().GetValue(), true
			case m.GetCounter() != nil:
				return m.GetCounter().GetValue(), true
			case m.GetHistogram() != nil:
				return float64(m.GetHistogram().GetSampleCount()), true
			}
		}
	}
	return 0, false
}

// counter 读一个 counter 序列，不存在视为 0
func (e *testEnv) counter(name string, labels map[string]string) float64 {
	e.t.Helper()
	v, _ := e.metric(name, labels)
	return v
}

// labelValues 列出某指标在某标签上的全部取值，用来核对旧序列是否被清理
func (e *testEnv) labelValues(name, label string) []string {
	e.t.Helper()
	families, err := e.registry.Gather()
	require.NoError(e.t, err)
	var out []string
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == label {
					out = append(out, lp.GetValue())
				}
			}
		}
	}
	return out
}

func (e *testEnv) gauge(name string) float64 {
	e.t.Helper()
	families, err := e.registry.Gather()
	require.NoError(e.t, err)
	for _, f := range families {
		if f.GetName() == name && len(f.GetMetric()) > 0 {
			return f.GetMetric()[0].GetGauge().GetValue()
		}
	}
	e.t.Fatalf("metric %s not registered", name)
	return 0
}

// assertCommitted 验收口径：revision、磁盘快照、gauge 三者都指向同一版，且不在降级态。
// 提交顺序是 Store → 写快照 → committed，测试通常先等到 GetConfig() 变化，此时 committed 可能还差几微秒，
// 所以先等 Revision() 到位再逐项断言；已经到位时立即通过
func (e *testEnv) assertCommitted(src *confsource.Source, rev int64, yaml string) {
	e.t.Helper()
	require.Eventually(e.t, func() bool { return src.Revision() == rev }, 5*time.Second, 10*time.Millisecond, "Revision() should reach %d, got %d", rev, src.Revision())
	require.Equal(e.t, yaml, e.snapshot(), "disk snapshot")
	require.Equal(e.t, float64(rev), e.gauge("confsource_loaded_revision"), "loaded_revision gauge")
	require.False(e.t, src.Degraded(), "Degraded()")
	require.Equal(e.t, float64(0), e.gauge("confsource_degraded"), "degraded gauge")
}

func nextWithin(t *testing.T, w config.Watcher, d time.Duration) []*config.KeyValue {
	t.Helper()
	type result struct {
		kvs []*config.KeyValue
		err error
	}
	ch := make(chan result, 1)
	go func() {
		kvs, err := w.Next()
		ch <- result{kvs, err}
	}()
	select {
	case r := <-ch:
		require.NoError(t, r.err)
		return r.kvs
	case <-time.After(d):
		t.Fatalf("no config delivered within %s", d)
		return nil
	}
}

func mustURL(t testingT, raw string) url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	require.NoError(t, err)
	return *u
}

func freePort(t testingT) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// logBuffer 并发安全的日志缓冲，用来断言某个 revision 被拒绝过
// grpcLogs 收集 gRPC 内部日志（如 too_many_pings 这类传输层错误）。grpclog 的 logger 是全局且不能在有连接运行时替换，
// 所以在 TestMain 里装一次，用例按需读取
var grpcLogs logBuffer

func TestMain(m *testing.M) {
	grpclog.SetLoggerV2(grpclog.NewLoggerV2(&grpcLogs, &grpcLogs, &grpcLogs))
	os.Exit(m.Run())
}

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// overwriteSnapshot 直接改写快照 yaml 而不动 meta，制造两者不配对的场景
func overwriteSnapshot(t *testing.T, env *testEnv, yaml string) {
	t.Helper()
	path := filepath.Join(env.snapshots, testService+".yaml")
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0o644))
}

// breakSnapshotDir 把快照目录换成一个普通文件，让后续写盘以 ENOTDIR 失败；旧快照挪到旁边保留
func (e *testEnv) breakSnapshotDir() {
	e.t.Helper()
	dir := e.snapshots
	require.NoError(e.t, os.Rename(dir, dir+".bak"))
	require.NoError(e.t, os.WriteFile(dir, []byte("not a directory"), 0o644))
}

func (e *testEnv) restoreSnapshotDir() {
	e.t.Helper()
	dir := e.snapshots
	require.NoError(e.t, os.Remove(dir))
	require.NoError(e.t, os.Rename(dir+".bak", dir))
}
