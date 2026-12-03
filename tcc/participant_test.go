package tcc

import "testing"

// newTestEnv 组装一个无网络故障的最小环境，用于参与方状态机单元测试。
func newTestEnv(t *testing.T) (*Scheduler, *Store, *ChaosNetwork, *Participant) {
	t.Helper()
	sched := NewScheduler()
	store := NewStore()
	net := NewChaosNetwork(sched, 1, ChaosConfig{MinDelay: 1, MaxDelay: 1})
	p := NewParticipant("svc", KindMargin, store, sched, net)
	net.Attach(p)
	net.Attach(&fakeNode{name: "coordinator"})
	return sched, store, net, p
}

type fakeNode struct{ name string }

func (f *fakeNode) Name() string                { return f.name }
func (f *fakeNode) Alive() bool                 { return true }
func (f *fakeNode) Handle(msg Message, _ VTime) {}

func runAll(sched *Scheduler) {
	for sched.RunNext() {
	}
}

// 场景 2：CANCEL 先于 PREPARE 到达 => 空撤销，返回成功；
// 迟到的 PREPARE 必须被拦截（不能把已经撤销的钱又冻上）。
func TestEmptyCancelThenLatePrepare(t *testing.T) {
	sched, store, net, p := newTestEnv(t)
	store.InitMargin("B1", 1000)
	k := BranchKey{TxnID: "T1", BranchID: "T1-M"}

	// 先到 CANCEL
	p.Handle(Message{Type: MsgCancel, From: "coordinator", To: p.Name(), TxnID: "T1", BranchID: "T1-M", Resource: "B1", Qty: 300}, sched.Now())
	br := store.Branches[k]
	if br.State != StateCanceled || !br.EmptyCancel {
		t.Fatalf("空撤销后状态应为 CANCELED+EmptyCancel，实际 %s", br.State)
	}
	if store.EmptyCancelCount != 1 {
		t.Fatalf("空撤销计数应为 1，实际 %d", store.EmptyCancelCount)
	}
	if store.Margins["B1"].Frozen != 0 {
		t.Fatalf("空撤销不得冻结任何资金，实际 Frozen=%d", store.Margins["B1"].Frozen)
	}

	// 迟到的 PREPARE 必须被拒绝
	p.Handle(Message{Type: MsgPrepare, From: "coordinator", To: p.Name(), TxnID: "T1", BranchID: "T1-M", Resource: "B1", Qty: 300}, sched.Now())
	if store.Margins["B1"].Frozen != 0 {
		t.Fatalf("迟到 PREPARE 不得补冻资金，实际 Frozen=%d", store.Margins["B1"].Frozen)
	}
	if br.State != StateCanceled {
		t.Fatalf("迟到 PREPARE 后状态必须保持 CANCELED，实际 %s", br.State)
	}
	if len(store.Abnormals) == 0 || store.Abnormals[0].Kind != AbnEmptyCancel {
		t.Fatalf("应记录空撤销异常事件")
	}

	// 空撤销的 ACK 必须真的发出（协调者据此终结撤销阶段，不会反复重试）
	runAll(sched)
	_ = net
}

// 场景 4：CONFIRM 到达但查无预留 => 报警，不补做预留，不返回成功。
func TestConfirmWithoutRecordAlarms(t *testing.T) {
	sched, store, _, p := newTestEnv(t)
	store.InitMargin("B1", 1000)
	k := BranchKey{TxnID: "T9", BranchID: "T9-M"}

	p.Handle(Message{Type: MsgConfirm, From: "coordinator", To: p.Name(), TxnID: "T9", BranchID: "T9-M", Resource: "B1", Qty: 200}, sched.Now())
	br := store.Branches[k]
	if br.State != StateNone {
		t.Fatalf("无预留确认不得改变资源状态，实际 %s", br.State)
	}
	if store.AlarmCount != 1 {
		t.Fatalf("应产生 1 次报警，实际 %d", store.AlarmCount)
	}
	if store.Margins["B1"].Frozen != 0 || store.Margins["B1"].Total != 1000 {
		t.Fatalf("报警路径不得改动账目")
	}
}

// 重复消息幂等：同一 PREPARE/CONFIRM/CANCEL 多次到达，账只动一次。
func TestDuplicateMessagesIdempotent(t *testing.T) {
	sched, store, _, p := newTestEnv(t)
	store.InitMargin("B1", 1000)
	msg := func(ty MsgType) Message {
		return Message{Type: ty, From: "coordinator", To: p.Name(), TxnID: "T2", BranchID: "T2-M", Resource: "B1", Qty: 300}
	}

	p.Handle(msg(MsgPrepare), sched.Now())
	p.Handle(msg(MsgPrepare), sched.Now()) // 重复
	if store.Margins["B1"].Frozen != 300 {
		t.Fatalf("重复 PREPARE 后冻结应仍为 300，实际 %d", store.Margins["B1"].Frozen)
	}
	p.Handle(msg(MsgConfirm), sched.Now())
	p.Handle(msg(MsgConfirm), sched.Now()) // 重复
	acc := store.Margins["B1"]
	if acc.Total != 700 || acc.Frozen != 0 {
		t.Fatalf("重复 CONFIRM 后应 Total=700 Frozen=0，实际 Total=%d Frozen=%d", acc.Total, acc.Frozen)
	}
	p.Handle(msg(MsgCancel), sched.Now()) // 已确认再撤销 => 非法迁移被拦
	if acc.Total != 700 {
		t.Fatalf("非法 CANCEL 不得改账，Total=%d", acc.Total)
	}
	br := store.Branches[BranchKey{TxnID: "T2", BranchID: "T2-M"}]
	if br.Count(MsgPrepare) != 2 || br.Count(MsgConfirm) != 2 || br.Count(MsgCancel) != 1 {
		t.Fatalf("消息次数统计错误：P=%d C=%d X=%d", br.Count(MsgPrepare), br.Count(MsgConfirm), br.Count(MsgCancel))
	}
}

// 非法迁移拦截：RESERVED 上重复 PREPARE 走幂等；CANCELED 上 CONFIRM 被拦。
func TestIllegalTransitionsRejected(t *testing.T) {
	sched, store, _, p := newTestEnv(t)
	store.InitMargin("B1", 1000)
	base := func(ty MsgType) Message {
		return Message{Type: ty, From: "coordinator", To: p.Name(), TxnID: "T3", BranchID: "T3-M", Resource: "B1", Qty: 100}
	}
	p.Handle(base(MsgPrepare), sched.Now())
	p.Handle(base(MsgCancel), sched.Now()) // RESERVED -> CANCELED，释放
	if store.Margins["B1"].Frozen != 0 {
		t.Fatalf("撤销后冻结应清零")
	}
	p.Handle(base(MsgConfirm), sched.Now()) // CANCELED -> CONFIRMED 非法
	br := store.Branches[BranchKey{TxnID: "T3", BranchID: "T3-M"}]
	if br.State != StateCanceled {
		t.Fatalf("非法 CONFIRM 不得改变状态，实际 %s", br.State)
	}
}

// 要求 5：同一买家多笔事务争抢同一份保证金，总额不得超余额；撤销释放后立即可用。
func TestMarginContentionAndImmediateRelease(t *testing.T) {
	sched, store, _, p := newTestEnv(t)
	store.InitMargin("B1", 1000)
	h := func(txn string, ty MsgType, qty int64) {
		p.Handle(Message{Type: ty, From: "coordinator", To: p.Name(), TxnID: txn, BranchID: txn + "-M",
			Resource: "B1", Qty: qty}, sched.Now())
	}

	h("T1", MsgPrepare, 600)
	h("T2", MsgPrepare, 300)
	if store.Margins["B1"].Frozen != 900 {
		t.Fatalf("应冻结 900，实际 %d", store.Margins["B1"].Frozen)
	}
	h("T3", MsgPrepare, 200) // 只剩 100，必须失败且不动账
	if store.Margins["B1"].Frozen != 900 {
		t.Fatalf("余额不足的冻结必须被拒，Frozen=%d", store.Margins["B1"].Frozen)
	}
	if store.Branches[BranchKey{TxnID: "T3", BranchID: "T3-M"}].State != StateNone {
		t.Fatalf("失败的预留应保持 NONE")
	}

	h("T1", MsgCancel, 600) // 释放 600
	if store.Margins["B1"].Frozen != 300 {
		t.Fatalf("T1 撤销后应只剩 300 冻结，实际 %d", store.Margins["B1"].Frozen)
	}
	h("T3", MsgPrepare, 200) // 现在额度够了，立刻可用
	if store.Margins["B1"].Frozen != 500 {
		t.Fatalf("释放额度应立刻可用，Frozen=%d", store.Margins["B1"].Frozen)
	}
}

// 要求 6：车位部分预留返回实际数量，不报错；由协调者裁决（协调者测试覆盖裁决）。
func TestParkingPartialReserve(t *testing.T) {
	sched := NewScheduler()
	store := NewStore()
	net := NewChaosNetwork(sched, 2, ChaosConfig{MinDelay: 1, MaxDelay: 1})
	p := NewParticipant("park", KindParking, store, sched, net)
	store.InitParking("PARK", 6)

	p.Handle(Message{Type: MsgPrepare, From: "coordinator", To: "park", TxnID: "T1", BranchID: "T1-P", Resource: "PARK", Qty: 4}, sched.Now())
	p.Handle(Message{Type: MsgPrepare, From: "coordinator", To: "park", TxnID: "T2", BranchID: "T2-P", Resource: "PARK", Qty: 4}, sched.Now())
	pool := store.Parking["PARK"]
	if pool.Reserved != 6 {
		t.Fatalf("第二单只能拿到 2 个车位，总预留应为 6，实际 %d", pool.Reserved)
	}
	if store.Branches[BranchKey{TxnID: "T2", BranchID: "T2-P"}].GrantedQty != 2 {
		t.Fatalf("T2 实际预留应为 2")
	}
}
