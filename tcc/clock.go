package tcc

import (
	"container/heap"
	"sync"
	"time"
)

// VTime 是仿真虚拟时间，1 个单位可理解为 1 毫秒。
// 整个仿真不使用 wall clock 做业务判断，保证固定种子完全可复现。
type VTime int64

const VMillis VTime = 1

// Timer 是 Scheduler 里的一个定时回调。
type Timer struct {
	at  VTime
	seq int64
	fn  func(now VTime)
	gen int64 // 归属代际，节点崩溃重启后旧代际的回调全部作废
	idx int
}

type timerHeap []*Timer

func (h timerHeap) Len() int { return len(h) }
func (h timerHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h timerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].idx = i
	h[j].idx = j
}
func (h *timerHeap) Push(x any) {
	t := x.(*Timer)
	t.idx = len(*h)
	*h = append(*h, t)
}
func (h *timerHeap) Pop() any {
	old := *h
	n := len(old)
	t := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return t
}

// Scheduler 是单线程虚拟时钟事件循环。
// 事件只在驱动 goroutine 里回调，业务代码之间没有数据竞争；
// 但网页会在其他 goroutine 读 Now/Pending，因此用 rwmu 保护，读侧取 RLock。
type Scheduler struct {
	rwmu    sync.RWMutex
	now     VTime
	timers  timerHeap
	seq     int64
	speed   float64 // 每个虚拟毫秒对应的真实睡眠时长倍数（0 = 尽快跑）
	stopped bool
}

func NewScheduler() *Scheduler {
	s := &Scheduler{speed: 0}
	heap.Init(&s.timers)
	return s
}

func (s *Scheduler) Now() VTime {
	s.rwmu.RLock()
	defer s.rwmu.RUnlock()
	return s.now
}

// SetSpeed 控制网页演示节奏：0 表示不限速尽快跑完，1 表示虚拟毫秒≈真实毫秒。
func (s *Scheduler) SetSpeed(v float64) {
	s.rwmu.Lock()
	s.speed = v
	s.rwmu.Unlock()
}
func (s *Scheduler) Speed() float64 {
	s.rwmu.RLock()
	defer s.rwmu.RUnlock()
	return s.speed
}

// After 安排在 at 时刻执行 fn。gen 用于崩溃作废：传 0 表示始终有效。
func (s *Scheduler) After(at VTime, gen int64, fn func(now VTime)) *Timer {
	s.rwmu.Lock()
	defer s.rwmu.Unlock()
	if at < s.now {
		at = s.now
	}
	s.seq++
	t := &Timer{at: at, seq: s.seq, fn: fn, gen: gen, idx: -1}
	heap.Push(&s.timers, t)
	return t
}

// AfterDelay 是相对时间版本，返回可取消的 Timer。
func (s *Scheduler) AfterDelay(d VTime, gen int64, fn func(now VTime)) *Timer {
	s.rwmu.RLock()
	at := s.now + d
	s.rwmu.RUnlock()
	return s.After(at, gen, fn)
}

func (s *Scheduler) Cancel(t *Timer) {
	if t == nil {
		return
	}
	s.rwmu.Lock()
	defer s.rwmu.Unlock()
	if t.idx < 0 {
		return
	}
	heap.Remove(&s.timers, t.idx)
	t.idx = -1
}

// CancelGeneration 作废某一代际的全部定时器。
// gen=0 的系统级事件（节点重启、事务提交）不属于任何节点代际，永远不会被作废。
func (s *Scheduler) CancelGeneration(gen int64) int {
	if gen == 0 {
		return 0
	}
	s.rwmu.Lock()
	defer s.rwmu.Unlock()
	removed := 0
	kept := make(timerHeap, 0, s.timers.Len())
	for s.timers.Len() > 0 {
		t := heap.Pop(&s.timers).(*Timer)
		if t.gen == gen {
			t.idx = -1
			removed++
			continue
		}
		kept = append(kept, t)
	}
	for _, t := range kept {
		heap.Push(&s.timers, t)
	}
	return removed
}

// Pending 返回尚未触发的定时事件数（用于终态核对：跑完必须为 0）。
func (s *Scheduler) Pending() int {
	s.rwmu.RLock()
	defer s.rwmu.RUnlock()
	return s.timers.Len()
}

// Purge 清空全部挂起定时器，返回清理数量。用于仿真收尾时清掉无主的系统事件。
func (s *Scheduler) Purge() int {
	s.rwmu.Lock()
	defer s.rwmu.Unlock()
	n := s.timers.Len()
	s.timers = timerHeap{}
	heap.Init(&s.timers)
	return n
}

func (s *Scheduler) Stop() {
	s.rwmu.Lock()
	s.stopped = true
	s.rwmu.Unlock()
}

// RunNext 触发最近的一个事件，返回 false 表示没有事件或已停止。
func (s *Scheduler) RunNext() bool {
	s.rwmu.Lock()
	if s.stopped || s.timers.Len() == 0 {
		s.rwmu.Unlock()
		return false
	}
	t := heap.Pop(&s.timers).(*Timer)
	t.idx = -1
	speed := s.speed
	if t.at > s.now {
		dt := t.at - s.now
		if speed > 0 {
			// 睡眠期间不持锁，避免网页查询被长睡眠阻塞
			s.rwmu.Unlock()
			time.Sleep(time.Duration(float64(dt) * speed * float64(time.Millisecond)))
			s.rwmu.Lock()
			// 睡眠期间可能被 Purge/Stop；该事件已弹出，直接执行即可
		}
		s.now = t.at
	}
	fn := t.fn
	s.rwmu.Unlock()
	fn(s.Now()) // 回调在锁外执行，避免与 Snapshot 的 RLock 形成锁竞争
	return true
}

// RunUntil 跑到没有事件、或虚拟时间超过 deadline、或 stop() 返回 true。
func (s *Scheduler) RunUntil(deadline VTime, stop func() bool) {
	for {
		s.rwmu.RLock()
		n := s.timers.Len()
		nextAt := VTime(1 << 62)
		if n > 0 {
			nextAt = s.timers[0].at
		}
		st := s.stopped
		s.rwmu.RUnlock()
		if n == 0 || st || nextAt > deadline || stop() {
			return
		}
		s.RunNext()
	}
}

// RunAll 跑空事件队列。
func (s *Scheduler) RunAll(stop func() bool) {
	s.RunUntil(1<<62, stop)
}
