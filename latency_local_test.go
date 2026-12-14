package mt5

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// TestLatencyLocal 测量 WebTerminal 账户查询（cmdAccount）的往返延迟。
// 需要环境变量 MT5LAT=1 才运行，避免影响常规测试。
// 输出 min / p50 / p90 / p99 / max，单位微秒。
func TestLatencyLocal(t *testing.T) {
	if os.Getenv("MT5LAT") != "1" {
		t.Skip("set MT5LAT=1 to run latency probe")
	}
	server := os.Getenv("MT5LATSERVER")
	ip := os.Getenv("MT5LATIP")
	loginStr := os.Getenv("MT5LATLOGIN")
	pass := os.Getenv("MT5LATPASS")
	if server == "" || ip == "" || loginStr == "" || pass == "" {
		t.Fatal("need MT5LATSERVER/MT5LATIP/MT5LATLOGIN/MT5LATPASS")
	}
	var account uint64
	fmt.Sscan(loginStr, &account)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	sess, err := login(ctx, server, ip, account, pass, http.DefaultClient, websocket.DefaultDialer)
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	defer sess.conn.Close()
	t.Logf("logged in as %d on %s (%s)", sess.accountID, server, sess.endpoint)

	const n = 50
	lat := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		if _, err := exchange(sess.conn, sess.key, cmdAccount, nil); err != nil {
			t.Logf("iter %d: %v", i, err)
			break
		}
		lat = append(lat, time.Since(start))
		time.Sleep(50 * time.Millisecond)
	}
	if len(lat) == 0 {
		t.Fatal("no samples")
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pick := func(p float64) time.Duration {
		idx := int(float64(len(lat)-1) * p)
		return lat[idx]
	}
	var sum time.Duration
	for _, d := range lat {
		sum += d
	}
	t.Logf("samples=%d  min=%dus  p50=%dus  p90=%dus  p99=%dus  max=%dus  avg=%dus",
		len(lat),
		lat[0].Microseconds(),
		pick(0.50).Microseconds(),
		pick(0.90).Microseconds(),
		pick(0.99).Microseconds(),
		lat[len(lat)-1].Microseconds(),
		(sum / time.Duration(len(lat))).Microseconds())
}
