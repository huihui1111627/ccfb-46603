package tcc

import (
	"fmt"
	"sync/atomic"
)

// Participant 一个 TCC 参与服务（保证金/货位/车位，同构实现）。
// 崩溃语义：Crash 后 Alive=false，网络投到本节点的消息按丢失统计；
// 磁盘 Store 不受影响，Restart 后凭分支状态机继续幂等处理迟到/重复消息。
type Participant struct {
	name  string
	kind  ServiceKind
	store *Store
	net   *ChaosNetwork
	sched *Scheduler
	alive atomic.Bool
	gen   atomic.Int64
}

func NewParticipant(name string, kind ServiceKind, store *Store, sched *Scheduler, net *ChaosNetwork) *Participant {
	p := &Participant{name: name, kind: kind, store: store, sched: sched, net: net}
	p.alive.Store(true)
	return p
}

func (p *Participant) Name() string      { return p.name }
func (p *Participant) Kind() ServiceKind { return p.kind }
func (p *Participant) Alive() bool       { return p.alive.Load() }

func (p *Participant) Crash() {
	// 原子翻转存活标志并推进代际；网络投递据此并发判断，无需额外大锁
	p.alive.Store(false)
	p.gen.Add(1)
}

func (p *Participant) Restart() {
	p.alive.Store(true)
	p.gen.Add(1)
}

func (p *Participant) reply(req Message, t MsgType, granted int64, reason string) {
	p.net.Send(Message{
		From: p.name, To: req.From, Type: t,
		TxnID: req.TxnID, BranchID: req.BranchID,
		Service: p.kind, Resource: req.Resource,
		Granted: granted, Reason: reason, InReplyTo: req.ID,
		PhaseSeq: req.PhaseSeq, // 原样带回阶段代际，协调者据此辨认迟到回执
	})
}

func (p *Participant) Handle(msg Message, now VTime) {
	if !p.alive.Load() { // 双保险：网络层已拦截，这里防御
		return
	}
	p.store.Lock()
	defer p.store.Unlock()
	switch msg.Type {
	case MsgPrepare:
		p.handlePrepare(msg, now)
	case MsgConfirm:
		p.handleConfirm(msg, now)
	case MsgCancel:
		p.handleCancel(msg, now)
	default:
		// 参与方不处理 ACK/NACK（那是协调者的事）
	}
}

func (p *Participant) key(msg Message) BranchKey {
	return BranchKey{TxnID: msg.TxnID, BranchID: msg.BranchID}
}

func (p *Participant) abnormal(r *BranchRecord, now VTime, kind AbnormalKind, result ArrivalResult, detail string) {
	p.store.AddAbnormal(AbnormalEvent{
		At: now, Node: p.name, TxnID: r.TxnID, BranchID: r.BranchID,
		Service: p.kind, Kind: kind, Result: result, Detail: detail,
	})
}

// handlePrepare 预留。状态机允许 NONE->RESERVED；其余已终结状态重复到达按规则处理。
func (p *Participant) handlePrepare(msg Message, now VTime) {
	k := p.key(msg)
	r, _ := p.store.EnsureBranch(k, p.name, p.kind, msg.Resource, msg.Qty, now)

	switch r.State {
	case StateReserved, StateConfirmed:
		// 重复的预留请求：幂等返回首次结果，不改账
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgPrepare, Result: ResultDuplicate, Granted: r.GrantedQty})
		p.reply(msg, MsgAck, r.GrantedQty, "")
		return
	case StateCanceled:
		// 该分支已撤销（典型：撤销先到触发了空撤销，预留请求迟到）。拒绝并留痕。
		detail := "PREPARE 到达时分支已是 CANCELED（可能空撤销先行），拒绝补做预留"
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgPrepare, Result: ResultReject, Detail: detail})
		p.abnormal(r, now, AbnInvalidTransition, ResultReject, detail)
		p.reply(msg, MsgNack, 0, detail)
		return
	}

	// StateNone：真正执行资源预留
	var granted int64
	var nackReason string
	switch p.kind {
	case KindMargin:
		if p.store.FreezeMargin(msg.Resource, k, msg.Qty) {
			granted = msg.Qty
		} else {
			nackReason = fmt.Sprintf("保证金余额不足：需冻结 %d，可用 %d", msg.Qty,
				p.store.Margins[msg.Resource].Total-p.store.Margins[msg.Resource].Frozen)
		}
	case KindCargo:
		if p.store.ReserveSlot(msg.Resource, msg.TxnID, msg.BranchID, now) {
			granted = msg.Qty
		} else {
			nackReason = "货位已被其他事务占用"
		}
	case KindParking:
		// 车位支持部分预留：有多少给多少，由协调者按本单规则裁决
		granted = p.store.ReserveParking(msg.Resource, k, msg.Qty)
	}

	if p.kind == KindParking {
		r.GrantedQty = granted
		r.State = StateReserved
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgPrepare, Result: ResultAccepted, Granted: granted})
		p.reply(msg, MsgAck, granted, "")
		return
	}

	if nackReason != "" {
		// 业务量不足是正常 NACK，档案保持 NONE，不算异常事件
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgPrepare, Result: ResultReject, Detail: nackReason})
		p.reply(msg, MsgNack, 0, nackReason)
		return
	}

	r.GrantedQty = granted
	r.State = StateReserved
	p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgPrepare, Result: ResultAccepted, Granted: granted})
	p.reply(msg, MsgAck, granted, "")
}

// handleConfirm 确认。只有 RESERVED 能确认；查无预留/未预留成功一律报警且不补做。
func (p *Participant) handleConfirm(msg Message, now VTime) {
	k := p.key(msg)
	r, existed := p.store.GetBranch(k)
	if !existed || r.State == StateNone {
		// 要求 4：确认到达却没有预留记录——单独报警，不返回成功，不顺手补预留
		r, _ = p.store.EnsureBranch(k, p.name, p.kind, msg.Resource, msg.Qty, now)
		detail := "CONFIRM 到达但查无预留记录（消息异常），拒绝确认并报警，未补做预留"
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgConfirm, Result: ResultNoRecordAlarm, Detail: detail})
		p.abnormal(r, now, AbnConfirmNoRecord, ResultNoRecordAlarm, detail)
		p.reply(msg, MsgNack, 0, "CONFIRM_NO_RECORD")
		return
	}

	switch r.State {
	case StateConfirmed:
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgConfirm, Result: ResultDuplicate})
		p.reply(msg, MsgAck, r.GrantedQty, "")
		return
	case StateCanceled:
		detail := "CONFIRM 到达时分支已 CANCELED，拒绝非法迁移"
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgConfirm, Result: ResultReject, Detail: detail})
		p.abnormal(r, now, AbnInvalidTransition, ResultReject, detail)
		p.reply(msg, MsgNack, 0, detail)
		return
	}

	// StateReserved -> CONFIRMED，提交资源
	switch p.kind {
	case KindMargin:
		p.store.ConfirmMargin(msg.Resource, k)
	case KindCargo:
		p.store.ConfirmSlot(msg.Resource, now)
	case KindParking:
		qty := msg.Granted
		if qty <= 0 {
			qty = r.GrantedQty
		}
		p.store.ConfirmParking(msg.Resource, k, qty)
	}
	r.State = StateConfirmed
	r.UpdatedAt = now
	p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgConfirm, Result: ResultAccepted, Granted: r.GrantedQty})
	p.reply(msg, MsgAck, r.GrantedQty, "")
}

// handleCancel 撤销。RESERVED->CANCELED 释放资源；NONE/查无记录记空撤销并返回成功。
func (p *Participant) handleCancel(msg Message, now VTime) {
	k := p.key(msg)
	r, existed := p.store.GetBranch(k)
	if !existed {
		// 要求 2：撤销先于预留到达，查无此单——记空撤销，返回成功，不让协调者反复重试
		r, _ = p.store.EnsureBranch(k, p.name, p.kind, msg.Resource, msg.Qty, now)
		r.State = StateCanceled
		r.EmptyCancel = true
		r.UpdatedAt = now
		detail := "空撤销：CANCEL 先于 PREPARE 到达，查无预留记录，返回成功"
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgCancel, Result: ResultEmptyCancel, Detail: detail})
		p.abnormal(r, now, AbnEmptyCancel, ResultEmptyCancel, detail)
		p.reply(msg, MsgAck, 0, "")
		return
	}

	switch r.State {
	case StateCanceled:
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgCancel, Result: ResultDuplicate})
		p.reply(msg, MsgAck, 0, "")
		return
	case StateConfirmed:
		detail := "CANCEL 到达时分支已 CONFIRMED，拒绝非法迁移"
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgCancel, Result: ResultReject, Detail: detail})
		p.abnormal(r, now, AbnInvalidTransition, ResultReject, detail)
		p.reply(msg, MsgNack, 0, detail)
		return
	case StateNone:
		// 档案存在但从未预留成功（预留被业务 NACK 后协调者仍广播撤销），等同空撤销
		r.State = StateCanceled
		r.EmptyCancel = true
		r.UpdatedAt = now
		detail := "空撤销：分支无有效预留（PREPARE 曾被拒或未到达），返回成功"
		p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgCancel, Result: ResultEmptyCancel, Detail: detail})
		p.abnormal(r, now, AbnEmptyCancel, ResultEmptyCancel, detail)
		p.reply(msg, MsgAck, 0, "")
		return
	}

	// StateReserved -> CANCELED，释放资源，额度立刻可被其他事务使用
	switch p.kind {
	case KindMargin:
		p.store.ReleaseMargin(msg.Resource, k)
	case KindCargo:
		p.store.ReleaseSlot(msg.Resource)
	case KindParking:
		p.store.ReleaseParking(msg.Resource, k)
	}
	r.State = StateCanceled
	r.UpdatedAt = now
	p.store.RecordArrival(r, ArrivalEvent{At: now, MsgID: msg.ID, Type: MsgCancel, Result: ResultAccepted})
	p.reply(msg, MsgAck, 0, "")
}
