package tcc

import (
	"fmt"
	"sort"
	"sync/atomic"
)

// RetryInterval 协调者在某阶段收齐回执前的重试间隔（虚拟时间）。
const RetryInterval VTime = 500

// Coordinator TCC 协调者。
// 决策顺序：先写 WAL（本仿真即 Store），再发网络消息；崩溃重启后按 WAL 重发，
// 因此任何“消息已发但决策未落盘”的窗口都不存在。
type Coordinator struct {
	name     string
	store    *Store
	net      *ChaosNetwork
	sched    *Scheduler
	services map[ServiceKind]string // 服务类型 -> 节点名
	alive    atomic.Bool
	gen      int64             // 仅在引擎 mu 串行化的路径（崩溃/重启/定时器回调）内访问
	timers   map[string]*Timer // txnID -> 当前重试定时器
}

func NewCoordinator(store *Store, sched *Scheduler, net *ChaosNetwork, services map[ServiceKind]string) *Coordinator {
	c := &Coordinator{
		name: "coordinator", store: store, sched: sched, net: net,
		services: services, timers: map[string]*Timer{},
	}
	c.alive.Store(true)
	return c
}

func (c *Coordinator) Name() string { return c.name }
func (c *Coordinator) Alive() bool  { return c.alive.Load() }

func (c *Coordinator) Crash() {
	if !c.alive.Load() {
		return
	}
	// 只作废本代际的业务定时器；gen=0 的系统级重启事件必须保留，否则节点永远无法恢复
	c.sched.CancelGeneration(c.gen)
	c.timers = map[string]*Timer{}
	c.alive.Store(false)
	c.gen++
}

// Restart 崩溃恢复：扫描 WAL，对所有未终结事务按当前阶段重发并重新挂重试定时器。
func (c *Coordinator) Restart(now VTime) {
	c.alive.Store(true)
	c.gen++
	c.store.Lock()
	defer c.store.Unlock()
	// 按 TxnID 排序恢复：map 遍历顺序随机，会破坏同种子复现性
	ids := make([]string, 0, len(c.store.Txns))
	for id := range c.store.Txns {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		t := c.store.Txns[id]
		if t.Phase == PhaseDoneConfirm || t.Phase == PhaseDoneCancel {
			continue
		}
		c.store.AppendTimeline(t, now, "协调者重启，按 WAL 恢复并重发未完成阶段的请求")
		c.broadcastPhase(t)
		c.armTimer(t)
	}
}

// StartTxn 受理一笔成交：写 PREPARING 日志，向所有分支发 PREPARE。
func (c *Coordinator) StartTxn(spec TxnSpec, now VTime) {
	c.store.Lock()
	defer c.store.Unlock()
	t := &TxnWAL{
		TxnID: spec.TxnID, Spec: spec, Phase: PhasePreparing,
		Acks: map[string]bool{}, AckPhase: map[string]int64{}, Granted: map[string]int64{},
		StartedAt: now,
	}
	c.store.PutTxn(t)
	c.store.AppendTimeline(t, now, fmt.Sprintf("受理事务 %s，发起 %d 个分支预留", spec.TxnID, len(spec.Branches)))
	c.broadcastPhase(t)
	c.armTimer(t)
}

func (c *Coordinator) target(svc ServiceKind) string { return c.services[svc] }

// broadcastPhase 按 WAL 中的当前阶段，向所有“尚未在本阶段回执”的分支重发请求。
func (c *Coordinator) broadcastPhase(t *TxnWAL) {
	for _, b := range t.Spec.Branches {
		if t.Acks[b.BranchID] && t.AckPhase[b.BranchID] == t.DecisionSeq {
			continue
		}
		var mtype MsgType
		switch t.Phase {
		case PhasePreparing:
			mtype = MsgPrepare
		case PhaseConfirming:
			mtype = MsgConfirm
		case PhaseCancelling:
			mtype = MsgCancel
		default:
			continue
		}
		msg := Message{
			From: c.name, To: c.target(b.Service), Type: mtype,
			TxnID: t.TxnID, BranchID: b.BranchID,
			Service: b.Service, Resource: b.Resource, Qty: b.Qty,
			PhaseSeq: t.DecisionSeq,
		}
		if t.Phase == PhaseConfirming {
			msg.Granted = t.Granted[b.BranchID]
		}
		c.net.Send(msg)
	}
}

// armTimer 挂一个重试定时器；DecisionSeq 保证崩溃/阶段切换前排队的旧回调作废。
func (c *Coordinator) armTimer(t *TxnWAL) {
	if old, ok := c.timers[t.TxnID]; ok {
		c.sched.Cancel(old)
	}
	seq := t.DecisionSeq
	gen := c.gen
	txnID := t.TxnID
	c.timers[txnID] = c.sched.AfterDelay(RetryInterval, gen, func(now VTime) {
		c.onRetry(txnID, seq, now)
	})
}

func (c *Coordinator) onRetry(txnID string, seq int64, now VTime) {
	if !c.alive.Load() {
		return
	}
	c.store.Lock()
	defer c.store.Unlock()
	t, ok := c.store.GetTxn(txnID)
	if !ok || t.DecisionSeq != seq || t.Phase == PhaseDoneConfirm || t.Phase == PhaseDoneCancel {
		return
	}
	c.store.AppendTimeline(t, now, fmt.Sprintf("重试定时器触发，重发 %s 阶段未回执的请求", t.Phase))
	c.broadcastPhase(t)
	c.armTimer(t)
}

func (c *Coordinator) Handle(msg Message, now VTime) {
	if !c.alive.Load() {
		return
	}
	if msg.Type != MsgAck && msg.Type != MsgNack {
		return
	}
	c.store.Lock()
	defer c.store.Unlock()
	t, ok := c.store.GetTxn(msg.TxnID)
	if !ok {
		c.store.AddAbnormal(AbnormalEvent{
			At: now, Node: c.name, TxnID: msg.TxnID, BranchID: msg.BranchID,
			Kind: AbnInvalidTransition, Result: ResultUnknownTxn,
			Detail: "回执到达但协调者查无此事务",
		})
		return
	}
	c.handleReply(t, msg, now)
}

func (c *Coordinator) specOf(t *TxnWAL, branchID string) (BranchSpec, bool) {
	for _, b := range t.Spec.Branches {
		if b.BranchID == branchID {
			return b, true
		}
	}
	return BranchSpec{}, false
}

func (c *Coordinator) handleReply(t *TxnWAL, msg Message, now VTime) {
	b, known := c.specOf(t, msg.BranchID)
	if !known {
		c.store.AppendTimeline(t, now, "收到未知分支 "+msg.BranchID+" 的回执，忽略")
		return
	}

	// 跨阶段的迟到回执：消息自带的阶段代际与当前阶段不一致，说明它回答的是
	// 旧阶段的请求（典型：PREPARE 的 ACK 在进入 CANCELLING 后才到达）。
	// 绝不能计入当前阶段，否则会在从未真正撤销/确认的分支上误判完成。
	if msg.PhaseSeq != t.DecisionSeq {
		c.store.AppendTimeline(t, now, fmt.Sprintf(
			"分支 %s 的 %s 回执属于旧阶段(seq=%d，当前 seq=%d)，忽略",
			msg.BranchID, msg.Type, msg.PhaseSeq, t.DecisionSeq))
		return
	}

	switch t.Phase {
	case PhasePreparing:
		if t.Acks[msg.BranchID] {
			// 同阶段重复回执（同一条请求的重复投递）：幂等忽略
			c.store.AppendTimeline(t, now, "分支 "+msg.BranchID+" 重复回执，忽略")
			return
		}
		if msg.Type == MsgNack {
			c.store.AppendTimeline(t, now, fmt.Sprintf("分支 %s 预留被拒（%s），整单进入撤销", msg.BranchID, msg.Reason))
			c.toCancelling(t, now)
			return
		}
		// ACK：记录实际预留量
		t.Acks[msg.BranchID] = true
		t.AckPhase[msg.BranchID] = t.DecisionSeq
		t.Granted[msg.BranchID] = msg.Granted
		c.store.AppendTimeline(t, now, fmt.Sprintf("分支 %s 预留成功，请求 %d 实际预留 %d",
			msg.BranchID, b.Qty, msg.Granted))
		if c.allAcked(t) {
			c.decideAfterPrepare(t, now)
		}

	case PhaseConfirming:
		if msg.Type == MsgNack {
			// 参与方报警类 NACK（如确认无预留）。重试无法解决，记时间线留痕，等待对账；
			// 正常混沌运行中该计数应为 0。
			c.store.AppendTimeline(t, now, fmt.Sprintf("分支 %s CONFIRM 被拒：%s（报警，等待对账）", msg.BranchID, msg.Reason))
			return
		}
		// 同阶段重复 ACK：必须用 AckPhase 判代际，Acks 里还留着 PREPARE 阶段的 true
		if t.Acks[msg.BranchID] && t.AckPhase[msg.BranchID] == t.DecisionSeq {
			return
		}
		t.Acks[msg.BranchID] = true
		t.AckPhase[msg.BranchID] = t.DecisionSeq
		if c.allAcked(t) {
			t.Phase = PhaseDoneConfirm
			t.DoneAt = now
			t.DecisionSeq++
			c.sched.Cancel(c.timers[t.TxnID])
			delete(c.timers, t.TxnID)
			c.store.AppendTimeline(t, now, "全部分支确认完成，事务终结（DONE_CONFIRMED）")
		}

	case PhaseCancelling:
		if msg.Type == MsgNack {
			c.store.AppendTimeline(t, now, fmt.Sprintf("分支 %s CANCEL 被拒：%s，等待重试", msg.BranchID, msg.Reason))
			return
		}
		if t.Acks[msg.BranchID] && t.AckPhase[msg.BranchID] == t.DecisionSeq {
			return // 同阶段重复 ACK
		}
		t.Acks[msg.BranchID] = true
		t.AckPhase[msg.BranchID] = t.DecisionSeq
		if c.allAcked(t) {
			t.Phase = PhaseDoneCancel
			t.DoneAt = now
			t.DecisionSeq++
			c.sched.Cancel(c.timers[t.TxnID])
			delete(c.timers, t.TxnID)
			c.store.AppendTimeline(t, now, "全部分支撤销完成，事务终结（DONE_CANCELLED）")
		}

	default:
		c.store.AppendTimeline(t, now, "终结事务收到迟到回执，忽略："+msg.BranchID)
	}
}

// allAcked 判断当前阶段（DecisionSeq 代际）的回执是否收齐。
func (c *Coordinator) allAcked(t *TxnWAL) bool {
	for _, b := range t.Spec.Branches {
		if !t.Acks[b.BranchID] || t.AckPhase[b.BranchID] != t.DecisionSeq {
			return false
		}
	}
	return true
}

// decideAfterPrepare 所有预留回执到齐后的裁决（含部分预留规则，要求 6）。
func (c *Coordinator) decideAfterPrepare(t *TxnWAL, now VTime) {
	for _, b := range t.Spec.Branches {
		got := t.Granted[b.BranchID]
		if got < b.Qty {
			if !b.AcceptPartial || got == 0 {
				c.store.AppendTimeline(t, now, fmt.Sprintf(
					"分支 %s 仅预留 %d/%d，本单规则不接受部分预留，整单撤销", b.BranchID, got, b.Qty))
				c.toCancelling(t, now)
				return
			}
			c.store.AppendTimeline(t, now, fmt.Sprintf(
				"分支 %s 部分预留 %d/%d，本单规则接受，按实际数量确认", b.BranchID, got, b.Qty))
		}
	}
	t.Phase = PhaseConfirming
	t.DecisionSeq++ // 新阶段代际：旧 Acks 保留用于识别迟到回执，allAcked 按新代际判断
	c.store.AppendTimeline(t, now, "预留阶段全部成功，进入确认阶段")
	c.broadcastPhase(t)
	c.armTimer(t)
}

func (c *Coordinator) toCancelling(t *TxnWAL, now VTime) {
	t.Phase = PhaseCancelling
	t.DecisionSeq++ // 新阶段代际：旧阶段的迟到回执不会被误计为撤销回执
	c.store.AppendTimeline(t, now, "进入撤销阶段，向全部分支广播 CANCEL")
	c.broadcastPhase(t)
	c.armTimer(t)
}
