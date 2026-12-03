package sim

import (
	"fmt"
	"testing"

	"auctiontcc/tcc"
)

// TestChaosReconcile 多固定种子全混沌：延迟/乱序/重复/丢消息 + 协调者与参与方随机崩溃。
// 跑完必须全部对账通过，且真实出现空撤销、非法迁移拦截、部分预留等场景（证明测试真的覆盖到了）。
func TestChaosReconcile(t *testing.T) {
	seeds := []int64{1, 7, 42, 100, 2026}
	totals := map[string]int64{}
	for _, seed := range seeds {
		cfg := DefaultConfig()
		cfg.Seed = seed
		e := NewEngine(cfg)
		e.RunBlocking()

		snap := e.Snapshot()
		rpt := snap.Reconcile
		if rpt == nil {
			t.Fatalf("seed=%d 未产出对账报告", seed)
		}
		if !rpt.OK {
			for _, c := range rpt.Checks {
				if !c.OK {
					t.Errorf("seed=%d 对账失败[%s]: %s", seed, c.Name, c.Detail)
				}
			}
			t.FailNow()
		}
		if rpt.AlarmCount != 0 {
			t.Fatalf("seed=%d 出现 %d 次确认无预留报警（正确实现应为 0）", seed, rpt.AlarmCount)
		}
		totals["emptyCancel"] += rpt.EmptyCancelCount
		totals["invalid"] += rpt.InvalidTransition
		totals["confirmed"] += int64(rpt.TxnConfirmed)
		totals["cancelled"] += int64(rpt.TxnCancelled)
		t.Logf("seed=%d 事务=%d(确认%d/撤销%d) 分支=%d 空撤销=%d 非法拦截=%d 网络=%+v",
			seed, rpt.TxnTotal, rpt.TxnConfirmed, rpt.TxnCancelled, rpt.BranchTotal,
			rpt.EmptyCancelCount, rpt.InvalidTransition, snap.Network)
	}

	// 混沌强度足够时这些场景必须真实发生过，否则说明测试没有覆盖到要求的路径
	if totals["emptyCancel"] == 0 {
		t.Fatal("多场仿真从未出现空撤销，场景覆盖不足")
	}
	if totals["invalid"] == 0 {
		t.Fatal("多场仿真从未拦截到非法状态迁移，场景覆盖不足")
	}
	if totals["confirmed"] == 0 || totals["cancelled"] == 0 {
		t.Fatal("应同时存在确认成功与整单撤销的事务")
	}
}

// TestDeterminism 同种子两次运行，对账数字与所有分支的消息次数必须逐字节一致。
func TestDeterminism(t *testing.T) {
	run := func() tcc.Snapshot {
		cfg := DefaultConfig()
		e := NewEngine(cfg)
		e.RunBlocking()
		return e.Snapshot()
	}
	a := run()
	b := run()
	if a.Network != b.Network {
		t.Fatalf("网络统计不确定: %+v != %+v", a.Network, b.Network)
	}
	if len(a.Txns) != len(b.Txns) {
		t.Fatal("事务数量不一致")
	}
	for i := range a.Txns {
		ta, tb := a.Txns[i], b.Txns[i]
		if ta.Phase != tb.Phase || len(ta.Branches) != len(tb.Branches) {
			t.Fatalf("事务 %s 结果不确定", ta.TxnID)
		}
		for j := range ta.Branches {
			ba, bb := ta.Branches[j], tb.Branches[j]
			if ba.State != bb.State || ba.PrepareCnt != bb.PrepareCnt ||
				ba.ConfirmCnt != bb.ConfirmCnt || ba.CancelCnt != bb.CancelCnt ||
				len(ba.Arrivals) != len(bb.Arrivals) {
				t.Fatalf("分支 %s/%s 消息轨迹不确定", ta.TxnID, ba.BranchID)
			}
		}
	}
}

// TestNoCrashBaseline 关闭崩溃只留网络混沌，同样必须全部对账通过。
func TestNoCrashBaseline(t *testing.T) {
	cfg := DefaultConfig()
	cfg.CrashEnabled = false
	e := NewEngine(cfg)
	e.RunBlocking()
	rpt := e.Snapshot().Reconcile
	if !rpt.OK {
		for _, c := range rpt.Checks {
			if !c.OK {
				t.Errorf("对账失败[%s]: %s", c.Name, c.Detail)
			}
		}
	}
	if rpt.AlarmCount != 0 {
		t.Fatalf("报警数应为 0，实际 %d", rpt.AlarmCount)
	}
}

func BenchmarkChaos200(b *testing.B) {
	for i := 0; i < b.N; i++ {
		cfg := DefaultConfig()
		cfg.Seed = int64(i)
		e := NewEngine(cfg)
		e.RunBlocking()
		if !e.Snapshot().Reconcile.OK {
			b.Fatal(fmt.Sprintf("seed=%d 对账失败", i))
		}
	}
}
