package sim

import (
	"fmt"
	"math/rand"
	"sync"

	"auctiontcc/tcc"
)

// Engine 持有一次完整仿真的全部组件，驱动虚拟时钟事件循环。
// 事件循环只在一个 goroutine 内跑；网页的控制/查询通过 mu 串行化，无数据竞争。
type Engine struct {
	mu    sync.Mutex
	cond  *sync.Cond
	cfg   Config
	rng   *rand.Rand
	sched *tcc.Scheduler
	net   *tcc.ChaosNetwork
	store *tcc.Store
	coord *tcc.Coordinator
	parts map[string]*tcc.Participant
	nodes []tcc.Node

	running   bool
	finished  bool
	report    *tcc.ReconcileReport
	submitted int
	deadline  tcc.VTime

	nodeNames []string
}

func NewEngine(cfg Config) *Engine {
	e := &Engine{cfg: cfg}
	e.cond = sync.NewCond(&e.mu)
	e.rng = rand.New(rand.NewSource(cfg.Seed))
	e.sched = tcc.NewScheduler()
	e.store = tcc.NewStore()
	e.net = tcc.NewChaosNetwork(e.sched, cfg.Seed+7919, tcc.ChaosConfig{
		LossRate: cfg.LossRate, DuplicateRate: cfg.DuplicateRate,
		MaxDuplicate: cfg.MaxDuplicate, MinDelay: cfg.MinDelay, MaxDelay: cfg.MaxDelay,
	})
	e.parts = map[string]*tcc.Participant{}

	margin := tcc.NewParticipant("margin-svc", tcc.KindMargin, e.store, e.sched, e.net)
	cargo := tcc.NewParticipant("cargo-svc", tcc.KindCargo, e.store, e.sched, e.net)
	parking := tcc.NewParticipant("parking-svc", tcc.KindParking, e.store, e.sched, e.net)
	e.parts[margin.Name()] = margin
	e.parts[cargo.Name()] = cargo
	e.parts[parking.Name()] = parking

	e.coord = tcc.NewCoordinator(e.store, e.sched, e.net, map[tcc.ServiceKind]string{
		tcc.KindMargin: margin.Name(), tcc.KindCargo: cargo.Name(),
		tcc.KindParking: parking.Name(),
	})
	e.nodes = []tcc.Node{e.coord, margin, cargo, parking}
	for _, n := range e.nodes {
		e.net.Attach(n)
		e.nodeNames = append(e.nodeNames, n.Name())
	}

	// 资源初始化
	for i := 0; i < cfg.BuyerCount; i++ {
		e.store.InitMargin(fmt.Sprintf("B%02d", i+1), cfg.MarginPerBuyer)
	}
	for i := 0; i < cfg.SlotCount; i++ {
		e.store.InitSlot(fmt.Sprintf("S%02d", i+1))
	}
	e.store.InitParking("PARK-MAIN", cfg.ParkingTotal)

	e.buildWorkload()
	return e
}

// buildWorkload 用固定种子生成全部成交单，并把提交动作排进虚拟时钟。
func (e *Engine) buildWorkload() {
	var t tcc.VTime
	for i := 0; i < e.cfg.TxnCount; i++ {
		t += tcc.VTime(60 + e.rng.Int63n(150))
		spec := e.makeTxn(i + 1)
		e.sched.After(t, 0, func(now tcc.VTime) {
			e.mu.Lock()
			defer e.mu.Unlock()
			if !e.finished {
				e.submitted++
				e.coord.StartTxn(spec, now)
			}
		})
	}
	// 安全截止时间：只用于检测“逻辑卡死”（正常情况下靠全终结条件收尾，不会撞到）
	e.deadline = t + 60000
}

// makeTxn 生成一单：1 个保证金分支 + 1~2 个货位分支 + 1 个车位分支。
func (e *Engine) makeTxn(seq int) tcc.TxnSpec {
	txnID := fmt.Sprintf("T%04d", seq)
	buyer := fmt.Sprintf("B%02d", 1+e.rng.Intn(e.cfg.BuyerCount))
	marginQty := int64(100 + e.rng.Int63n(220)) // 单笔 100~319，配合买家总额制造适度争抢
	spec := tcc.TxnSpec{TxnID: txnID}
	spec.Branches = append(spec.Branches, tcc.BranchSpec{
		BranchID: txnID + "-M", Service: tcc.KindMargin, Resource: buyer, Qty: marginQty,
	})

	slotN := 1
	if e.rng.Intn(100) < 25 { // 25% 的单买两个货位：同一参与方同单出现多次
		slotN = 2
	}
	used := map[string]bool{}
	for j := 0; j < slotN; j++ {
		slotID := fmt.Sprintf("S%02d", 1+e.rng.Intn(e.cfg.SlotCount))
		if used[slotID] { // 同一单不重复占同一货位
			j--
			continue
		}
		used[slotID] = true
		spec.Branches = append(spec.Branches, tcc.BranchSpec{
			BranchID: fmt.Sprintf("%s-C%d", txnID, j+1), Service: tcc.KindCargo,
			Resource: slotID, Qty: 1,
		})
	}

	parkQty := int64(1 + e.rng.Intn(2)) // 要 1~2 个车位；池容量大于并发在途量，部分预留仍偶发
	spec.Branches = append(spec.Branches, tcc.BranchSpec{
		BranchID: txnID + "-P", Service: tcc.KindParking, Resource: "PARK-MAIN",
		Qty: parkQty, AcceptPartial: e.rng.Intn(100) < 50, // 一半的单接受部分车位
	})
	return spec
}

// scheduleCrashes 持续随机挑节点崩溃/重启。参与方与协调者都会崩。
func (e *Engine) scheduleCrashes() {
	if !e.cfg.CrashEnabled {
		return
	}
	var next func()
	next = func() {
		gap := e.cfg.CrashIntervalMin + tcc.VTime(e.rng.Int63n(int64(e.cfg.CrashIntervalMax-e.cfg.CrashIntervalMin)+1))
		e.sched.AfterDelay(gap, 0, func(now tcc.VTime) {
			e.mu.Lock()
			defer e.mu.Unlock()
			if e.finished {
				return
			}
			name := e.nodeNames[e.rng.Intn(len(e.nodeNames))]
			var down tcc.VTime
			if e.cfg.DownMax > e.cfg.DownMin {
				down = e.cfg.DownMin + tcc.VTime(e.rng.Int63n(int64(e.cfg.DownMax-e.cfg.DownMin)+1))
			} else {
				down = e.cfg.DownMin
			}
			if name == e.coord.Name() {
				if e.coord.Alive() {
					e.coord.Crash()
					e.sched.AfterDelay(down, 0, func(now2 tcc.VTime) {
						e.mu.Lock()
						defer e.mu.Unlock()
						if e.finished {
							return
						}
						e.coord.Restart(now2)
					})
				}
			} else if p, ok := e.parts[name]; ok && p.Alive() {
				p.Crash()
				e.sched.AfterDelay(down, 0, func(now2 tcc.VTime) {
					e.mu.Lock()
					defer e.mu.Unlock()
					if e.finished {
						return
					}
					p.Restart()
				})
			}
			next()
		})
	}
	next()
}

// RunBlocking 一次性跑完整场仿真（测试用，paced=false 时全速）。
func (e *Engine) RunBlocking() {
	e.mu.Lock()
	e.running = true
	e.scheduleCrashes()
	e.mu.Unlock()

	for {
		e.mu.Lock()
		if e.finished {
			e.mu.Unlock()
			return
		}
		if !e.running { // 暂停中：等待
			e.cond.Wait()
			e.mu.Unlock()
			continue
		}
		// 收尾条件：没有在途消息、没有挂起定时器、所有事务均已终结。
		// 安全截止时间兜底，防止逻辑缺陷导致无限运行。
		if e.allTxnsDone() && e.net.Inflight() == 0 && e.sched.Pending() == 0 {
			e.finishLocked()
			e.mu.Unlock()
			return
		}
		if e.sched.Pending() == 0 || e.sched.Now() > e.deadline {
			if e.sched.Pending() == 0 {
				e.finishLocked()
			} else {
				// 撞截止时间：本身就是异常，照样跑对账，让 invariant 失败暴露问题
				e.finishLocked()
			}
			e.mu.Unlock()
			return
		}
		e.mu.Unlock()
		e.sched.RunNext() // 内部按 speed 决定是否真实睡眠
	}
}

// allTxnsDone 必须持有 mu。
func (e *Engine) allTxnsDone() bool {
	if e.submitted < e.cfg.TxnCount {
		return false
	}
	for _, t := range e.store.Txns {
		if t.Phase != tcc.PhaseDoneConfirm && t.Phase != tcc.PhaseDoneCancel {
			return false
		}
	}
	return len(e.store.Txns) == e.cfg.TxnCount
}

// finishLocked 必须持有 mu。跑终态对账。
func (e *Engine) finishLocked() {
	if e.finished {
		return
	}
	e.finished = true
	e.running = false
	// 先对账（此时挂起的应只剩崩溃注入链等无主系统事件，业务定时器必须已全部取消），
	// 再清理，避免 Purge 把真实泄漏也一起抹掉。
	rpt := tcc.Reconcile(e.store, e.net, e.sched, e.cfg.SuspiciousAge)
	e.report = &rpt
	e.sched.Purge()
	e.cond.Broadcast()
}

// ---- 网页控制 ----

func (e *Engine) Start() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.finished || e.running {
		return
	}
	e.running = true
	e.cond.Broadcast()
}

func (e *Engine) Pause() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.running = false
}

func (e *Engine) SetSpeed(v float64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.sched.SetSpeed(v)
}

func (e *Engine) Speed() float64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sched.Speed()
}

// CrashNode 把崩溃动作投递为调度器事件（零延迟）。
// 节点状态只允许在事件循环线程变更，与消息处理/定时器回调保持同一线程模型，
// 从根本上消除控制接口与事件循环之间的数据竞争。
func (e *Engine) CrashNode(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if name == e.coord.Name() {
		if !e.coord.Alive() {
			return fmt.Errorf("节点 %s 已宕机", name)
		}
	} else if p, ok := e.parts[name]; !ok {
		return fmt.Errorf("未知节点 %s", name)
	} else if !p.Alive() {
		return fmt.Errorf("节点 %s 已宕机", name)
	}
	e.sched.AfterDelay(0, 0, func(now tcc.VTime) {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.finished {
			return
		}
		if name == e.coord.Name() {
			if e.coord.Alive() {
				e.coord.Crash()
			}
			return
		}
		if p, ok := e.parts[name]; ok && p.Alive() {
			p.Crash()
		}
	})
	return nil
}

// RestartNode 同理，把恢复动作投递回事件循环线程执行。
func (e *Engine) RestartNode(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if name == e.coord.Name() {
		if e.coord.Alive() {
			return fmt.Errorf("节点 %s 本就存活", name)
		}
	} else if p, ok := e.parts[name]; !ok {
		return fmt.Errorf("未知节点 %s", name)
	} else if p.Alive() {
		return fmt.Errorf("节点 %s 本就存活", name)
	}
	e.sched.AfterDelay(0, 0, func(now tcc.VTime) {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.finished {
			return
		}
		if name == e.coord.Name() {
			if !e.coord.Alive() {
				e.coord.Restart(now)
			}
			return
		}
		if p, ok := e.parts[name]; ok && !p.Alive() {
			p.Restart()
		}
	})
	return nil
}

func (e *Engine) Snapshot() tcc.Snapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	nodes := make([]tcc.NodeView, 0, len(e.nodes))
	for _, n := range e.nodes {
		kind := "coordinator"
		if p, ok := n.(*tcc.Participant); ok {
			kind = string(p.Kind())
		}
		nodes = append(nodes, tcc.NodeView{Name: n.Name(), Kind: kind, Alive: n.Alive()})
	}
	return tcc.BuildSnapshot(e.store, e.sched, e.net, nodes, e.running, e.finished,
		e.submitted, e.cfg.TxnCount, e.cfg.SuspiciousAge, e.report)
}

func (e *Engine) Config() Config { return e.cfg }
