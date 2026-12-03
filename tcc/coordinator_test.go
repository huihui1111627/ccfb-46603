package tcc

import "testing"

func reliableCfg() ChaosConfig {
	return ChaosConfig{MinDelay: 1, MaxDelay: 3, MaxDuplicate: 1}
}

func sampleTxn(acceptPartial bool, parkQty int64) TxnSpec {
	return TxnSpec{
		TxnID: "T1",
		Branches: []BranchSpec{
			{BranchID: "T1-M", Service: KindMargin, Resource: "B1", Qty: 300},
			{BranchID: "T1-C1", Service: KindCargo, Resource: "S01", Qty: 1},
			{BranchID: "T1-P", Service: KindParking, Resource: "PARK", Qty: parkQty, AcceptPartial: acceptPartial},
		},
	}
}

// 全链路正常路径：预留->确认，所有分支 CONFIRMED，账目正确。
func TestCoordinatorHappyPath(t *testing.T) {
	sched, store, _, coord, _, _, _ := newCoordEnv(1, reliableCfg())
	coord.StartTxn(sampleTxn(true, 2), sched.Now())
	drain(sched, 10000)

	txn := store.Txns["T1"]
	if txn.Phase != PhaseDoneConfirm {
		t.Fatalf("事务应完成确认，实际 %s；时间线: %+v", txn.Phase, txn.Timeline)
	}
	for _, b := range txn.Spec.Branches {
		br := store.Branches[BranchKey{TxnID: "T1", BranchID: b.BranchID}]
		if br.State != StateConfirmed {
			t.Fatalf("分支 %s 应为 CONFIRMED，实际 %s", b.BranchID, br.State)
		}
	}
	acc := store.Margins["B1"]
	if acc.Total != 700 || acc.Frozen != 0 || len(acc.Holds) != 0 {
		t.Fatalf("确认后保证金 Total=700/Frozen=0/无hold，实际 %+v", acc)
	}
	if store.Parking["PARK"].Occupied != 2 {
		t.Fatalf("车位应占用 2，实际 %d", store.Parking["PARK"].Occupied)
	}
	if sched.Pending() != 0 {
		t.Fatalf("终结后不得有挂起定时器")
	}
}

// 部分预留 + 不接受 => 整单撤销，所有资源回到初始。
func TestPartialReserveRejectedWholeCancel(t *testing.T) {
	sched, store, _, coord, _, _, _ := newCoordEnv(2, reliableCfg())
	coord.StartTxn(sampleTxn(false, 8), sched.Now()) // 池子只有 6 个
	drain(sched, 10000)

	txn := store.Txns["T1"]
	if txn.Phase != PhaseDoneCancel {
		t.Fatalf("应整单撤销，实际 %s", txn.Phase)
	}
	for _, b := range txn.Spec.Branches {
		br := store.Branches[BranchKey{TxnID: "T1", BranchID: b.BranchID}]
		if br.State != StateCanceled {
			t.Fatalf("分支 %s 应为 CANCELED，实际 %s", b.BranchID, br.State)
		}
	}
	if store.Margins["B1"].Frozen != 0 || store.Margins["B1"].Total != 1000 {
		t.Fatalf("撤销后保证金应复原")
	}
	if store.Slots["S01"].State != StateNone {
		t.Fatalf("撤销后货位应空闲")
	}
	if store.Parking["PARK"].Reserved != 0 {
		t.Fatalf("撤销后车位预留应清零，实际 %d", store.Parking["PARK"].Reserved)
	}
}

// 部分预留 + 接受 => 按实际数量确认。
func TestPartialReserveAccepted(t *testing.T) {
	sched, store, _, coord, _, _, _ := newCoordEnv(3, reliableCfg())
	coord.StartTxn(sampleTxn(true, 8), sched.Now())
	drain(sched, 10000)

	txn := store.Txns["T1"]
	if txn.Phase != PhaseDoneConfirm {
		t.Fatalf("应确认完成，实际 %s", txn.Phase)
	}
	if txn.Granted["T1-P"] != 6 {
		t.Fatalf("车位实际预留应为 6，记录为 %d", txn.Granted["T1-P"])
	}
	if store.Parking["PARK"].Occupied != 6 {
		t.Fatalf("车位应占用 6，实际 %d", store.Parking["PARK"].Occupied)
	}
}

// 协调者在事务进行中崩溃，重启后凭 WAL 恢复并最终完成。
func TestCoordinatorCrashRecovery(t *testing.T) {
	sched, store, net, coord, _, _, _ := newCoordEnv(4, reliableCfg())
	coord.StartTxn(sampleTxn(true, 2), sched.Now())

	// 跑几个事件后让协调者崩溃，再继续跑一会儿（参与方的 ACK 在网络里继续投递但被丢）
	for i := 0; i < 3; i++ {
		sched.RunNext()
	}
	coord.Crash()
	drain(sched, 200)
	if coord.Alive() {
		t.Fatal("协调者应为宕机状态")
	}
	coord.Restart(sched.Now())
	drain(sched, 10000)

	txn := store.Txns["T1"]
	if txn.Phase != PhaseDoneConfirm {
		t.Fatalf("崩溃恢复后应完成确认，实际 %s；时间线 %+v", txn.Phase, txn.Timeline)
	}
	rpt := Reconcile(store, net, sched, 999999)
	// 正常网络下在途消息也应清零
	for _, c := range rpt.Checks {
		if !c.OK {
			t.Fatalf("对账检查 %s 失败: %s", c.Name, c.Detail)
		}
	}
}

// 参与方崩溃：消息在宕机期间丢失，靠协调者重试定时器最终全部送达并完成。
func TestParticipantCrashAndRetry(t *testing.T) {
	sched, store, net, coord, margin, _, _ := newCoordEnv(5, reliableCfg())
	coord.StartTxn(sampleTxn(true, 2), sched.Now())
	for i := 0; i < 4; i++ {
		sched.RunNext()
	}
	margin.Crash()
	drain(sched, 300) // 跨越多个重试周期，消息持续丢失
	margin.Restart()
	drain(sched, 20000)

	txn := store.Txns["T1"]
	if txn.Phase != PhaseDoneConfirm {
		t.Fatalf("参与方恢复+重试后应完成确认，实际 %s", txn.Phase)
	}
	if net.Stats().TargetDown == 0 {
		t.Fatal("应统计到目标宕机导致的丢消息")
	}
}
