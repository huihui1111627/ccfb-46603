package sim

import (
	"sync"
	"testing"
	"time"

	"auctiontcc/tcc"
)

// TestConcurrentSnapshot 仿真全速运行的同时，多个“网页请求”在其他 goroutine
// 并发读快照、调速，配合 -race 验证调度器/网络/存储/节点存活标志在跨线程访问下
// 无数据竞争、无死锁，最终对账必须通过。
//
// 故障由虚拟时间事件编排（经公开 CrashNode/RestartNode 封送进事件循环），
// 崩溃与恢复成对、留有恢复窗口；真实 goroutine 的并发压力集中在只读快照与调速，
// 与“网页 500ms 轮询 + 人工点崩溃按钮（封送为事件）”的实际使用模型一致。
func TestConcurrentSnapshot(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Seed = 99
	cfg.CrashEnabled = false // 用本测试显式编排的故障序列
	e := NewEngine(cfg)
	e.SetSpeed(0)

	// 周期性故障：每 1200 虚拟毫秒让一个节点崩 350 虚拟毫秒再恢复。
	// 周期大于重试间隔(500)+网络最大延迟(120)，保证有足够存活窗口推进事务。
	nodes := []string{"coordinator", "margin-svc", "cargo-svc", "parking-svc"}
	var scheduleFaults func(round int)
	scheduleFaults = func(round int) {
		e.sched.AfterDelay(1200, 0, func(now tcc.VTime) {
			if e.Snapshot().Finished {
				return
			}
			name := nodes[round%len(nodes)]
			if err := e.CrashNode(name); err == nil {
				e.sched.AfterDelay(350, 0, func(tcc.VTime) { _ = e.RestartNode(name) })
			}
			scheduleFaults(round + 1)
		})
	}
	scheduleFaults(0)

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// 仿真驱动
	wg.Add(1)
	go func() {
		defer wg.Done()
		e.RunBlocking()
	}()

	// 并发快照读取 + 调速（模拟多标签页网页轮询，跨 goroutine 读全部共享状态）
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
					s := e.Snapshot()
					_ = s.Now
					_ = e.Speed()
					e.SetSpeed(0)
				}
			}
		}()
	}

	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if e.Snapshot().Finished {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	rpt := e.Snapshot().Reconcile
	if rpt == nil {
		t.Fatal("未产出对账报告")
	}
	if !rpt.OK {
		t.Fatalf("并发扰动后对账失败，未决事务=%d", rpt.TxnOpen)
	}
}
