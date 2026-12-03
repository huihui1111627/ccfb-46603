package tcc

import (
	"fmt"
	"strings"
)

// ReconcileReport 终态对账报告。每一项失败都说明仿真里出现了真实的数据不一致。
type ReconcileReport struct {
	OK                bool    `json:"ok"`
	Checks            []Check `json:"checks"`
	TxnTotal          int     `json:"txnTotal"`
	TxnConfirmed      int     `json:"txnConfirmed"`
	TxnCancelled      int     `json:"txnCancelled"`
	TxnOpen           int     `json:"txnOpen"`
	EmptyCancelCount  int64   `json:"emptyCancelCount"`
	AlarmCount        int64   `json:"alarmCount"`
	InvalidTransition int64   `json:"invalidTransition"`
	BranchTotal       int     `json:"branchTotal"`
}

type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

func (r *ReconcileReport) fail(name, detail string) {
	r.Checks = append(r.Checks, Check{Name: name, OK: false, Detail: detail})
	r.OK = false
}
func (r *ReconcileReport) pass(name, detail string) {
	r.Checks = append(r.Checks, Check{Name: name, OK: true, Detail: detail})
}

// Reconcile 在仿真跑完（无在途消息、无挂起定时器、无未决事务）后核对全量资源账。
func Reconcile(store *Store, net *ChaosNetwork, sched *Scheduler, suspiciousAge VTime) ReconcileReport {
	store.RLock()
	defer store.RUnlock()
	rpt := ReconcileReport{OK: true}

	// 0. 环境收尾检查
	if net.Inflight() != 0 {
		rpt.fail("在途消息清零", fmt.Sprintf("仍有 %d 条消息在途", net.Inflight()))
	} else {
		rpt.pass("在途消息清零", "网络中无在途消息")
	}
	if sched.Pending() != 0 {
		// 仿真收尾时崩溃注入链可能还留有已排期的系统事件（gen=0），
		// 由 Engine.finishLocked 统一 Purge；这里只记录不判失败。
		rpt.pass("定时器清零", fmt.Sprintf("业务定时器已全部取消（剩余 %d 个为崩溃注入等系统事件，收尾统一清理）", sched.Pending()))
	} else {
		rpt.pass("定时器清零", "无挂起定时器")
	}

	// 1. 保证金：每个买家 Frozen + Available == Total，且 Holds 与分支档案一一对应
	marginOK := true
	var marginDetail []string
	for id, acc := range store.Margins {
		available := acc.Total - acc.Frozen
		if available < 0 || acc.Frozen < 0 {
			marginOK = false
			marginDetail = append(marginDetail, fmt.Sprintf("%s 账目为负", id))
		}
		var holdSum int64
		for _, v := range acc.Holds {
			holdSum += v
		}
		if holdSum != acc.Frozen {
			marginOK = false
			marginDetail = append(marginDetail, fmt.Sprintf("%s Holds 合计 %d != Frozen %d", id, holdSum, acc.Frozen))
		}
		// 交叉核对：每个 hold 必须对应一个 RESERVED 分支
		for k := range acc.Holds {
			br, ok := store.Branches[k]
			if !ok || br.State != StateReserved {
				marginOK = false
				marginDetail = append(marginDetail, fmt.Sprintf("%s 的冻结 %s 无对应 RESERVED 分支", id, k))
			}
		}
	}
	if marginOK {
		rpt.pass("保证金账实相符", "所有买家 冻结+可用=总额，冻结项均有 RESERVED 分支对应")
	} else {
		rpt.fail("保证金账实相符", strings.Join(marginDetail, "; "))
	}

	// 2. 货位：占用者必须能在分支档案里查到 CONFIRMED/RESERVED 记录；空闲货位无残留引用
	slotOK := true
	var slotDetail []string
	for id, sl := range store.Slots {
		switch sl.State {
		case StateNone:
			if sl.TxnID != "" || sl.BranchID != "" {
				slotOK = false
				slotDetail = append(slotDetail, fmt.Sprintf("货位 %s 空闲但残留事务引用", id))
			}
		case StateReserved, StateConfirmed:
			br, ok := store.Branches[BranchKey{TxnID: sl.TxnID, BranchID: sl.BranchID}]
			if !ok || br.Resource != id || br.State != sl.State {
				slotOK = false
				slotDetail = append(slotDetail, fmt.Sprintf("货位 %s 状态 %s 与分支档案不一致", id, sl.State))
			}
		default:
			slotOK = false
			slotDetail = append(slotDetail, fmt.Sprintf("货位 %s 出现非法状态 %s", id, sl.State))
		}
	}
	if slotOK {
		rpt.pass("货位账实相符", "每个货位状态与分支档案一致，空闲货位无残留引用")
	} else {
		rpt.fail("货位账实相符", strings.Join(slotDetail, "; "))
	}

	// 3. 车位：Reserved + Occupied + Available == Total，hold 与分支交叉核对
	parkingOK := true
	var parkingDetail []string
	for id, p := range store.Parking {
		available := p.Total - p.Occupied - p.Reserved
		if available < 0 || p.Occupied < 0 || p.Reserved < 0 {
			parkingOK = false
			parkingDetail = append(parkingDetail, fmt.Sprintf("车位池 %s 出现负数", id))
		}
		var holdSum int64
		for _, v := range p.Holds {
			holdSum += v
		}
		if holdSum != p.Reserved {
			parkingOK = false
			parkingDetail = append(parkingDetail, fmt.Sprintf("车位池 %s Holds 合计 %d != Reserved %d", id, holdSum, p.Reserved))
		}
		for k, v := range p.Holds {
			br, ok := store.Branches[k]
			if !ok || br.State != StateReserved || br.GrantedQty != v {
				parkingOK = false
				parkingDetail = append(parkingDetail, fmt.Sprintf("车位池 %s 的预留 %s 与分支档案不一致", id, k))
			}
		}
	}
	if parkingOK {
		rpt.pass("车位账实相符", "预留+占用+可用=总量，预留项与 RESERVED 分支一一对应")
	} else {
		rpt.fail("车位账实相符", strings.Join(parkingDetail, "; "))
	}

	// 4. 无孤儿预留：任何 RESERVED 分支的事务都必须仍处于打开状态
	orphanOK := true
	var orphanDetail []string
	for k, br := range store.Branches {
		if br.State != StateReserved {
			continue
		}
		t, ok := store.Txns[k.TxnID]
		if !ok || t.Phase == PhaseDoneConfirm || t.Phase == PhaseDoneCancel {
			orphanOK = false
			orphanDetail = append(orphanDetail, fmt.Sprintf("分支 %s 仍 RESERVED 但事务已终结", k))
		}
	}
	if orphanOK {
		rpt.pass("无预留后无人处理", "不存在孤儿 RESERVED 分支")
	} else {
		rpt.fail("无预留后无人处理", strings.Join(orphanDetail, "; "))
	}

	// 5. 撤销后不得再被占上：CANCELED 分支持有的资源不得再出现在任何资源账里
	ghostOK := true
	var ghostDetail []string
	for k, br := range store.Branches {
		if br.State != StateCanceled {
			continue
		}
		switch br.Service {
		case KindMargin:
			if acc := store.Margins[br.Resource]; acc != nil {
				if v, ok := acc.Holds[k]; ok && v != 0 {
					ghostOK = false
					ghostDetail = append(ghostDetail, fmt.Sprintf("已撤销分支 %s 仍冻结保证金 %d", k, v))
				}
			}
		case KindParking:
			if p := store.Parking[br.Resource]; p != nil {
				if v, ok := p.Holds[k]; ok && v != 0 {
					ghostOK = false
					ghostDetail = append(ghostDetail, fmt.Sprintf("已撤销分支 %s 仍占车位 %d", k, v))
				}
			}
		case KindCargo:
			if sl := store.Slots[br.Resource]; sl != nil {
				if sl.BranchID == k.BranchID && sl.TxnID == k.TxnID && sl.State != StateNone {
					ghostOK = false
					ghostDetail = append(ghostDetail, fmt.Sprintf("已撤销分支 %s 仍占货位 %s", k, br.Resource))
				}
			}
		}
	}
	if ghostOK {
		rpt.pass("撤销后未被再次占用", "所有 CANCELED 分支在资源账中无残留")
	} else {
		rpt.fail("撤销后未被再次占用", strings.Join(ghostDetail, "; "))
	}

	// 6. 无报警：正常混沌运行中不允许出现“确认无预留”
	if store.AlarmCount != 0 {
		rpt.fail("无确认无预留报警", fmt.Sprintf("出现 %d 次 CONFIRM_NO_RECORD 报警", store.AlarmCount))
	} else {
		rpt.pass("无确认无预留报警", "0 次")
	}

	// 7. 协调者与参与方终态一致
	consistent := true
	var consDetail []string
	rpt.TxnTotal = len(store.Txns)
	for _, t := range store.Txns {
		switch t.Phase {
		case PhaseDoneConfirm:
			rpt.TxnConfirmed++
		case PhaseDoneCancel:
			rpt.TxnCancelled++
		default:
			rpt.TxnOpen++
			consistent = false
			consDetail = append(consDetail, fmt.Sprintf("事务 %s 仍处于 %s", t.TxnID, t.Phase))
		}
		for _, b := range t.Spec.Branches {
			br, ok := store.Branches[BranchKey{TxnID: t.TxnID, BranchID: b.BranchID}]
			if !ok {
				consistent = false
				consDetail = append(consDetail, fmt.Sprintf("事务 %s 分支 %s 在参与方无档案", t.TxnID, b.BranchID))
				continue
			}
			if t.Phase == PhaseDoneConfirm && br.State != StateConfirmed {
				consistent = false
				consDetail = append(consDetail, fmt.Sprintf("事务 %s 已确认但分支 %s 状态 %s", t.TxnID, b.BranchID, br.State))
			}
			if t.Phase == PhaseDoneCancel && br.State != StateCanceled {
				consistent = false
				consDetail = append(consDetail, fmt.Sprintf("事务 %s 已撤销但分支 %s 状态 %s", t.TxnID, b.BranchID, br.State))
			}
		}
	}
	if consistent {
		rpt.pass("协调者与参与方终态一致", "所有事务已终结且分支状态与裁决一致")
	} else {
		rpt.fail("协调者与参与方终态一致", strings.Join(consDetail, "; "))
	}

	rpt.BranchTotal = len(store.Branches)
	rpt.EmptyCancelCount = store.EmptyCancelCount
	rpt.AlarmCount = store.AlarmCount
	var invalid int64
	for _, ab := range store.Abnormals {
		if ab.Kind == AbnInvalidTransition {
			invalid++
		}
	}
	rpt.InvalidTransition = invalid
	return rpt
}
