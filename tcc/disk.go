package tcc

import "sync"

// ArrivalEvent 记录一条请求消息到达某参与方的事实。
type ArrivalEvent struct {
	Seq     int64         `json:"seq"`
	At      VTime         `json:"at"`
	MsgID   int64         `json:"msgId"`
	Type    MsgType       `json:"type"`
	Result  ArrivalResult `json:"result"`
	Detail  string        `json:"detail,omitempty"`
	Granted int64         `json:"granted,omitempty"`
}

// AbnormalEvent 被拦截的异常请求 / 报警。
type AbnormalEvent struct {
	Seq      int64         `json:"seq"`
	At       VTime         `json:"at"`
	Node     string        `json:"node"`
	TxnID    string        `json:"txnId"`
	BranchID string        `json:"branchId,omitempty"`
	Service  ServiceKind   `json:"service,omitempty"`
	Kind     AbnormalKind  `json:"kind"`
	Result   ArrivalResult `json:"result"`
	Detail   string        `json:"detail"`
}

// BranchRecord 参与方为“某事务的某一次预留”维护的完整档案。
type BranchRecord struct {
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
}

func (r *BranchRecord) Count(t MsgType) int {
	n := 0
	for _, a := range r.Arrivals {
		if a.Type == t {
			n++
		}
	}
	return n
}

// MarginAccount 一个买家的保证金账。
// 不变量：Frozen + Available == Total，且 Frozen <= Total。
type MarginAccount struct {
	BuyerID string `json:"buyerId"`
	Total   int64  `json:"total"`
	Frozen  int64  `json:"frozen"`
	// Holds: branchKey -> 冻结金额。撤销即删，释放的额度立刻对其他事务可用。
	Holds map[BranchKey]int64 `json:"-"`
}

// SlotState 一个货位的状态。
type SlotState struct {
	SlotID   string      `json:"slotId"`
	State    BranchState `json:"state"` // NONE=空闲, RESERVED, CONFIRMED=已成交占用, CANCELED=已释放(回到NONE)
	TxnID    string      `json:"txnId,omitempty"`
	BranchID string      `json:"branchId,omitempty"`
	Since    VTime       `json:"since"`
}

// ParkingPool 物流车位池。
// 不变量：Occupied + Reserved + Available == Total。
type ParkingPool struct {
	Resource string              `json:"resource"`
	Total    int64               `json:"total"`
	Reserved int64               `json:"reserved"`
	Occupied int64               `json:"occupied"`
	Holds    map[BranchKey]int64 `json:"-"`
}

// TxnPhase 协调者视角的事务阶段。
type TxnPhase string

const (
	PhasePreparing   TxnPhase = "PREPARING"
	PhaseConfirming  TxnPhase = "CONFIRMING"
	PhaseCancelling  TxnPhase = "CANCELLING"
	PhaseDoneConfirm TxnPhase = "DONE_CONFIRMED"
	PhaseDoneCancel  TxnPhase = "DONE_CANCELLED"
)

// TxnTimelineEvent 协调者侧的决策/回执时间线，网页按序展示。
type TxnTimelineEvent struct {
	At     VTime  `json:"at"`
	Detail string `json:"detail"`
}

// TxnWAL 协调者为每笔事务写的预写日志，崩溃后据此恢复。
type TxnWAL struct {
	TxnID string   `json:"txnId"`
	Spec  TxnSpec  `json:"spec"`
	Phase TxnPhase `json:"phase"`
	// Acks: branchID -> 是否在“当前阶段”收到成功回执。
	// 阶段推进时不清空（旧阶段的迟到回执还要据此识别并丢弃），
	// 而是用 PhaseSeq 区分回执归属。
	Acks map[string]bool `json:"acks"`
	// AckPhase: branchID -> 该回执对应的阶段序号（每次阶段推进 +1）。
	AckPhase map[string]int64 `json:"ackPhase"`
	// Granted: branchID -> PREPARE 实际预留到的数量。
	Granted   map[string]int64   `json:"granted"`
	Timeline  []TxnTimelineEvent `json:"timeline"`
	StartedAt VTime              `json:"startedAt"`
	DoneAt    VTime              `json:"doneAt,omitempty"`
	// DecisionSeq 每次阶段推进自增：作废崩溃前排队的旧超时回调，并标记回执代际。
	DecisionSeq int64 `json:"decisionSeq"`
}

// Store 是“掉电不丢、重启还在”的持久化层（本仿真用带锁内存模拟磁盘）。
// 节点崩溃只清运行时态（generation、定时器、网络句柄），Store 原样保留。
type Store struct {
	mu sync.RWMutex

	arrivalSeq  int64
	abnormalSeq int64

	// 参与方数据
	Branches  map[BranchKey]*BranchRecord `json:"-"`
	Abnormals []AbnormalEvent             `json:"abnormals"`
	Margins   map[string]*MarginAccount   `json:"-"`
	Slots     map[string]*SlotState       `json:"-"`
	Parking   map[string]*ParkingPool     `json:"-"`

	// 协调者数据
	Txns map[string]*TxnWAL `json:"-"`

	// 统计：空撤销次数（同时也能从 Abnormals 聚合，单独留计数器便于核对）
	EmptyCancelCount int64 `json:"emptyCancelCount"`
	AlarmCount       int64 `json:"alarmCount"`
}

func NewStore() *Store {
	return &Store{
		Branches: map[BranchKey]*BranchRecord{},
		Margins:  map[string]*MarginAccount{},
		Slots:    map[string]*SlotState{},
		Parking:  map[string]*ParkingPool{},
		Txns:     map[string]*TxnWAL{},
	}
}

func (s *Store) Lock()    { s.mu.Lock() }
func (s *Store) Unlock()  { s.mu.Unlock() }
func (s *Store) RLock()   { s.mu.RLock() }
func (s *Store) RUnlock() { s.mu.RUnlock() }

// ---- 分支档案 ----

func (s *Store) GetBranch(k BranchKey) (*BranchRecord, bool) {
	r, ok := s.Branches[k]
	return r, ok
}

// EnsureBranch 取或建分支档案，返回档案与是否新建。
func (s *Store) EnsureBranch(k BranchKey, node string, svc ServiceKind, resource string, qty int64, now VTime) (*BranchRecord, bool) {
	if r, ok := s.Branches[k]; ok {
		return r, false
	}
	r := &BranchRecord{
		TxnID: k.TxnID, BranchID: k.BranchID, Node: node, Service: svc,
		Resource: resource, ReqQty: qty, State: StateNone,
		CreatedAt: now, UpdatedAt: now,
	}
	s.Branches[k] = r
	return r, true
}

func (s *Store) RecordArrival(r *BranchRecord, ev ArrivalEvent) {
	s.arrivalSeq++
	ev.Seq = s.arrivalSeq
	r.Arrivals = append(r.Arrivals, ev)
	r.UpdatedAt = ev.At
}

func (s *Store) AddAbnormal(ev AbnormalEvent) {
	s.abnormalSeq++
	ev.Seq = s.abnormalSeq
	s.Abnormals = append(s.Abnormals, ev)
	if ev.Kind == AbnEmptyCancel {
		s.EmptyCancelCount++
	}
	if ev.Kind == AbnConfirmNoRecord {
		s.AlarmCount++
	}
}

// ---- 保证金 ----

func (s *Store) InitMargin(buyerID string, total int64) {
	s.Margins[buyerID] = &MarginAccount{
		BuyerID: buyerID, Total: total, Holds: map[BranchKey]int64{},
	}
}

// FreezeMargin 尝试冻结。余额不足返回 false，不动账。
func (s *Store) FreezeMargin(buyerID string, k BranchKey, qty int64) bool {
	acc := s.Margins[buyerID]
	if acc.Total-acc.Frozen < qty {
		return false
	}
	acc.Frozen += qty
	acc.Holds[k] += qty
	return true
}

// ConfirmMargin 确认=真正扣款，冻结额与总额同时下降。
func (s *Store) ConfirmMargin(buyerID string, k BranchKey) int64 {
	acc := s.Margins[buyerID]
	qty := acc.Holds[k]
	delete(acc.Holds, k)
	acc.Frozen -= qty
	acc.Total -= qty
	return qty
}

// ReleaseMargin 撤销=释放冻结，额度立刻可被其他事务使用。
func (s *Store) ReleaseMargin(buyerID string, k BranchKey) int64 {
	acc := s.Margins[buyerID]
	qty := acc.Holds[k]
	delete(acc.Holds, k)
	acc.Frozen -= qty
	return qty
}

// ---- 货位 ----

func (s *Store) InitSlot(slotID string) {
	s.Slots[slotID] = &SlotState{SlotID: slotID, State: StateNone}
}

// ReserveSlot 预留货位，已被别人占着返回 false。
func (s *Store) ReserveSlot(slotID, txnID, branchID string, now VTime) bool {
	sl := s.Slots[slotID]
	if sl.State != StateNone {
		return false
	}
	sl.State = StateReserved
	sl.TxnID, sl.BranchID, sl.Since = txnID, branchID, now
	return true
}

func (s *Store) ConfirmSlot(slotID string, now VTime) {
	sl := s.Slots[slotID]
	sl.State = StateConfirmed
	sl.Since = now
}

func (s *Store) ReleaseSlot(slotID string) {
	sl := s.Slots[slotID]
	sl.State = StateNone
	sl.TxnID, sl.BranchID = "", ""
}

// ---- 车位 ----

func (s *Store) InitParking(resource string, total int64) {
	s.Parking[resource] = &ParkingPool{
		Resource: resource, Total: total, Holds: map[BranchKey]int64{},
	}
}

// ReserveParking 在剩余容量内尽量预留，返回实际拿到的数量（可能为 0 或少于请求）。
func (s *Store) ReserveParking(resource string, k BranchKey, qty int64) int64 {
	p := s.Parking[resource]
	avail := p.Total - p.Occupied - p.Reserved
	got := qty
	if got > avail {
		got = avail
	}
	if got < 0 {
		got = 0
	}
	p.Reserved += got
	p.Holds[k] += got
	return got
}

func (s *Store) ConfirmParking(resource string, k BranchKey, qty int64) {
	p := s.Parking[resource]
	p.Holds[k] -= qty
	if p.Holds[k] <= 0 {
		delete(p.Holds, k)
	}
	p.Reserved -= qty
	p.Occupied += qty
}

func (s *Store) ReleaseParking(resource string, k BranchKey) int64 {
	p := s.Parking[resource]
	qty := p.Holds[k]
	delete(p.Holds, k)
	p.Reserved -= qty
	return qty
}

// ---- 协调者 WAL ----

func (s *Store) GetTxn(txnID string) (*TxnWAL, bool) {
	t, ok := s.Txns[txnID]
	return t, ok
}

func (s *Store) PutTxn(t *TxnWAL) { s.Txns[t.TxnID] = t }

func (s *Store) AppendTimeline(t *TxnWAL, now VTime, detail string) {
	t.Timeline = append(t.Timeline, TxnTimelineEvent{At: now, Detail: detail})
}
