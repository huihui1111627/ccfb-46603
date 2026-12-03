package tcc

import (
	"math/rand"
	"sync"
)

// Node 是可以挂在混沌网络上的节点（协调者或参与方）。
type Node interface {
	Name() string
	Alive() bool
	Handle(msg Message, now VTime)
}

// NetworkStats 网络层统计（含被丢弃、重复、乱序的消息数）。
type NetworkStats struct {
	Sent       int64 `json:"sent"`
	Delivered  int64 `json:"delivered"`
	Lost       int64 `json:"lost"`       // 直接丢弃
	Duplicated int64 `json:"duplicated"` // 额外复制的份数
	TargetDown int64 `json:"targetDown"` // 目标节点宕机导致的丢弃
}

// ChaosConfig 描述网络故障注入概率，全部由固定种子的 rand 驱动。
type ChaosConfig struct {
	LossRate      float64 // 每条副本独立的丢弃概率
	DuplicateRate float64 // 产生额外副本的概率
	MaxDuplicate  int     // 单条消息最多复制份数
	MinDelay      VTime
	MaxDelay      VTime
	// Reorder 不做显式实现：每条消息独立随机延迟，天然产生乱序。
}

// ChaosNetwork 模拟可延迟、乱序、重复、丢消息的网络。
// 投递动作本身也是 Scheduler 上的定时事件，节点崩溃期间投到的消息按丢失统计，
// 节点崩溃只作废自己的定时器，不会清掉在途消息——因此“撤销早于预留到达”
// 这类真实场景可以自然发生。
type ChaosNetwork struct {
	mu       sync.RWMutex
	sched    *Scheduler
	rng      *rand.Rand
	cfg      ChaosConfig
	nodes    map[string]Node
	stats    NetworkStats
	inflight int
	msgSeq   int64
}

// NewChaosNetwork 创建混沌网络。网络持有自己的独立 rng（由 seed 派生），
// 与引擎工作负载 rng 隔离：节点崩溃/重启可能发生在其他 goroutine，
// 独立 rng 配网络锁保证并发安全与固定种子可复现。
func NewChaosNetwork(sched *Scheduler, seed int64, cfg ChaosConfig) *ChaosNetwork {
	if cfg.MaxDuplicate <= 0 {
		cfg.MaxDuplicate = 1
	}
	if cfg.MaxDelay < cfg.MinDelay {
		cfg.MaxDelay = cfg.MinDelay
	}
	return &ChaosNetwork{
		sched: sched,
		rng:   rand.New(rand.NewSource(seed)),
		cfg:   cfg,
		nodes: map[string]Node{},
	}
}

func (n *ChaosNetwork) Attach(node Node) {
	n.mu.Lock()
	n.nodes[node.Name()] = node
	n.mu.Unlock()
}

func (n *ChaosNetwork) Stats() NetworkStats {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.stats
}

func (n *ChaosNetwork) Inflight() int {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.inflight
}

// delayLocked 调用方必须持有 n.mu。
func (n *ChaosNetwork) delayLocked() VTime {
	span := int64(n.cfg.MaxDelay - n.cfg.MinDelay)
	if span <= 0 {
		return n.cfg.MinDelay
	}
	return n.cfg.MinDelay + VTime(n.rng.Int63n(span+1))
}

// sendOne 安排一份消息副本的投递。丢失在投递时刻掷骰子决定，
// 这样延迟期间目标节点崩溃也能被真实模拟出来。
func (n *ChaosNetwork) sendOne(msg Message) {
	n.mu.Lock()
	at := n.sched.Now() + n.delayLocked()
	n.inflight++
	n.mu.Unlock()
	n.sched.After(at, 0, func(now VTime) {
		n.mu.Lock()
		n.inflight--
		lost := n.rng.Float64() < n.cfg.LossRate
		target, ok := n.nodes[msg.To]
		alive := ok && target.Alive()
		if lost {
			n.stats.Lost++
			n.mu.Unlock()
			return
		}
		if !alive {
			n.stats.TargetDown++
			n.stats.Lost++
			n.mu.Unlock()
			return
		}
		n.stats.Delivered++
		n.mu.Unlock()
		target.Handle(msg, now)
	})
}

// Send 发送一条消息，按配置可能产生多份副本（重复消息）。
// 副本共享同一消息 ID，参与方据此识别“同一条请求的重复投递”。
func (n *ChaosNetwork) Send(msg Message) {
	n.mu.Lock()
	n.stats.Sent++
	n.msgSeq++
	msg.ID = n.msgSeq
	dup := n.rng.Float64() < n.cfg.DuplicateRate
	copies := 0
	if dup {
		copies = 1 + n.rng.Intn(n.cfg.MaxDuplicate)
		n.stats.Duplicated += int64(copies)
	}
	n.mu.Unlock()
	msg.SentAt = n.sched.Now()
	n.sendOne(msg)
	for i := 0; i < copies; i++ {
		n.sendOne(msg) // 副本保留原 ID，业务侧据此识别重复
	}
}
