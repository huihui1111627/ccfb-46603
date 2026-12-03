package tcc

import "sort"

// 以下结构是网页只读快照，全部在 RLock 下一次性构建。

type BranchView struct {
	TxnID       string         `json:"txnId"`
	BranchID    string         `json:"branchId"`
	Node        string         `json:"node"`
	Service     ServiceKind    `json:"service"`
	Resource    string         `json:"resource"`
	ReqQty      int64          `json:"reqQty"`
	GrantedQty  int64          `json:"grantedQty"`
	State       BranchState    `json:"state"`
	EmptyCancel bool           `json:"emptyCancel"`
	Arrivals    []ArrivalEvent `json:"arrivals"`
	CreatedAt   VTime          `json:"createdAt"`
	UpdatedAt   VTime          `json:"updatedAt"`
	PrepareCnt  int            `json:"prepareCnt"`
	ConfirmCnt  int            `json:"confirmCnt"`
	CancelCnt   int            `json:"cancelCnt"`
}

type TxnView struct {
	TxnID     string             `json:"txnId"`
	Phase     TxnPhase           `json:"phase"`
	StartedAt VTime              `json:"startedAt"`
	DoneAt    VTime              `json:"doneAt"`
	Timeline  []TxnTimelineEvent `json:"timeline"`
	Branches  []BranchView       `json:"branches"`
}

type HoldView struct {
	TxnID      string      `json:"txnId"`
	BranchID   string      `json:"branchId"`
	Service    ServiceKind `json:"service"`
	Resource   string      `json:"resource"`
	Qty        int64       `json:"qty"`
	Since      VTime       `json:"since"`
	Age        VTime       `json:"age"`
	Suspicious bool        `json:"suspicious"`
}

type MarginView struct {
	BuyerID   string     `json:"buyerId"`
	Total     int64      `json:"total"`
	Frozen    int64      `json:"frozen"`
	Available int64      `json:"available"`
	Holds     []HoldView `json:"holds"`
}

type SlotView struct {
	SlotID   string      `json:"slotId"`
	State    BranchState `json:"state"`
	TxnID    string      `json:"txnId,omitempty"`
	BranchID string      `json:"branchId,omitempty"`
	Since    VTime       `json:"since"`
	Age      VTime       `json:"age"`
}

type ParkingView struct {
	Resource  string     `json:"resource"`
	Total     int64      `json:"total"`
	Reserved  int64      `json:"reserved"`
	Occupied  int64      `json:"occupied"`
	Available int64      `json:"available"`
	Holds     []HoldView `json:"holds"`
}

type AbnormalView struct {
	Seq      int64         `json:"seq"`
	At       VTime         `json:"at"`
	Node     string        `json:"node"`
	TxnID    string        `json:"txnId"`
	BranchID string        `json:"branchId"`
	Service  ServiceKind   `json:"service"`
	Kind     AbnormalKind  `json:"kind"`
	Result   ArrivalResult `json:"result"`
	Detail   string        `json:"detail"`
}

type NodeView struct {
	Name  string `json:"name"`
	Kind  string `json:"kind"`
	Alive bool   `json:"alive"`
}

type Snapshot struct {
	Now           VTime            `json:"now"`
	Running       bool             `json:"running"`
	Finished      bool             `json:"finished"`
	Nodes         []NodeView       `json:"nodes"`
	Txns          []TxnView        `json:"txns"`
	Margins       []MarginView     `json:"margins"`
	Slots         []SlotView       `json:"slots"`
	Parking       []ParkingView    `json:"parking"`
	Abnormals     []AbnormalView   `json:"abnormals"`
	Network       NetworkStats     `json:"network"`
	EmptyCancel   int64            `json:"emptyCancel"`
	Alarms        int64            `json:"alarms"`
	Inflight      int              `json:"inflight"`
	SuspiciousAge VTime            `json:"suspiciousAge"`
	Reconcile     *ReconcileReport `json:"reconcile,omitempty"`
	SubmittedTxns int              `json:"submittedTxns"`
	PlannedTxns   int              `json:"plannedTxns"`
}

func branchToView(br *BranchRecord) BranchView {
	return BranchView{
		TxnID: br.TxnID, BranchID: br.BranchID, Node: br.Node, Service: br.Service,
		Resource: br.Resource, ReqQty: br.ReqQty, GrantedQty: br.GrantedQty,
		State: br.State, EmptyCancel: br.EmptyCancel, Arrivals: br.Arrivals,
		CreatedAt: br.CreatedAt, UpdatedAt: br.UpdatedAt,
		PrepareCnt: br.Count(MsgPrepare), ConfirmCnt: br.Count(MsgConfirm), CancelCnt: br.Count(MsgCancel),
	}
}

// BuildSnapshot 在 RLock 下构建全量只读快照。
func BuildSnapshot(store *Store, sched *Scheduler, net *ChaosNetwork, nodes []NodeView,
	running, finished bool, submitted, planned int, suspiciousAge VTime, rpt *ReconcileReport) Snapshot {

	store.RLock()
	defer store.RUnlock()
	now := sched.Now()
	snap := Snapshot{
		Now: now, Running: running, Finished: finished, Nodes: nodes,
		Network: net.Stats(), EmptyCancel: store.EmptyCancelCount, Alarms: store.AlarmCount,
		Inflight: net.Inflight(), SuspiciousAge: suspiciousAge, Reconcile: rpt,
		SubmittedTxns: submitted, PlannedTxns: planned,
		Txns: []TxnView{}, Margins: []MarginView{}, Slots: []SlotView{},
		Parking: []ParkingView{}, Abnormals: []AbnormalView{},
	}

	// 事务（按 TxnID 排序，稳定展示）
	txnIDs := make([]string, 0, len(store.Txns))
	for id := range store.Txns {
		txnIDs = append(txnIDs, id)
	}
	sort.Strings(txnIDs)
	for _, id := range txnIDs {
		t := store.Txns[id]
		tv := TxnView{
			TxnID: t.TxnID, Phase: t.Phase, StartedAt: t.StartedAt, DoneAt: t.DoneAt,
			Timeline: t.Timeline, Branches: []BranchView{},
		}
		for _, b := range t.Spec.Branches {
			if br, ok := store.Branches[BranchKey{TxnID: t.TxnID, BranchID: b.BranchID}]; ok {
				tv.Branches = append(tv.Branches, branchToView(br))
			} else {
				// 消息还没到过参与方：补一个占位视图，网页能看到“尚未到达”
				tv.Branches = append(tv.Branches, BranchView{
					TxnID: t.TxnID, BranchID: b.BranchID, Service: b.Service,
					Resource: b.Resource, ReqQty: b.Qty, State: StateNone,
					Arrivals: []ArrivalEvent{},
				})
			}
		}
		sort.Slice(tv.Branches, func(i, j int) bool { return tv.Branches[i].BranchID < tv.Branches[j].BranchID })
		snap.Txns = append(snap.Txns, tv)
	}

	// 保证金账户
	buyerIDs := make([]string, 0, len(store.Margins))
	for id := range store.Margins {
		buyerIDs = append(buyerIDs, id)
	}
	sort.Strings(buyerIDs)
	for _, id := range buyerIDs {
		acc := store.Margins[id]
		mv := MarginView{
			BuyerID: id, Total: acc.Total, Frozen: acc.Frozen, Available: acc.Total - acc.Frozen,
			Holds: []HoldView{},
		}
		for k, qty := range acc.Holds {
			br := store.Branches[k]
			var since VTime
			if br != nil {
				since = br.CreatedAt
			}
			age := now - since
			mv.Holds = append(mv.Holds, HoldView{
				TxnID: k.TxnID, BranchID: k.BranchID, Service: KindMargin,
				Resource: id, Qty: qty, Since: since, Age: age,
				Suspicious: age > suspiciousAge,
			})
		}
		sort.Slice(mv.Holds, func(i, j int) bool { return mv.Holds[i].BranchID < mv.Holds[j].BranchID })
		snap.Margins = append(snap.Margins, mv)
	}

	// 货位
	slotIDs := make([]string, 0, len(store.Slots))
	for id := range store.Slots {
		slotIDs = append(slotIDs, id)
	}
	sort.Strings(slotIDs)
	for _, id := range slotIDs {
		sl := store.Slots[id]
		sv := SlotView{SlotID: id, State: sl.State, TxnID: sl.TxnID, BranchID: sl.BranchID, Since: sl.Since}
		if sl.State != StateNone {
			sv.Age = now - sl.Since
		}
		snap.Slots = append(snap.Slots, sv)
	}

	// 车位
	parkIDs := make([]string, 0, len(store.Parking))
	for id := range store.Parking {
		parkIDs = append(parkIDs, id)
	}
	sort.Strings(parkIDs)
	for _, id := range parkIDs {
		p := store.Parking[id]
		pv := ParkingView{
			Resource: id, Total: p.Total, Reserved: p.Reserved, Occupied: p.Occupied,
			Available: p.Total - p.Occupied - p.Reserved, Holds: []HoldView{},
		}
		for k, qty := range p.Holds {
			br := store.Branches[k]
			var since VTime
			if br != nil {
				since = br.CreatedAt
			}
			age := now - since
			pv.Holds = append(pv.Holds, HoldView{
				TxnID: k.TxnID, BranchID: k.BranchID, Service: KindParking,
				Resource: id, Qty: qty, Since: since, Age: age,
				Suspicious: age > suspiciousAge,
			})
		}
		sort.Slice(pv.Holds, func(i, j int) bool { return pv.Holds[i].BranchID < pv.Holds[j].BranchID })
		snap.Parking = append(snap.Parking, pv)
	}

	// 异常事件（倒序：最新的在前）
	for i := len(store.Abnormals) - 1; i >= 0; i-- {
		a := store.Abnormals[i]
		snap.Abnormals = append(snap.Abnormals, AbnormalView{
			Seq: a.Seq, At: a.At, Node: a.Node, TxnID: a.TxnID, BranchID: a.BranchID,
			Service: a.Service, Kind: a.Kind, Result: a.Result, Detail: a.Detail,
		})
	}
	return snap
}
