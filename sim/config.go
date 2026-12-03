package sim

import "auctiontcc/tcc"

// Config 一次仿真的全部输入。固定 seed + 固定配置 => 完全可复现。
type Config struct {
	Seed           int64
	TxnCount       int   // 成交单数
	BuyerCount     int   // 买家数（同一份保证金会被多笔成交争抢）
	SlotCount      int   // 货位总数
	ParkingTotal   int64 // 物流车位总量
	MarginPerBuyer int64 // 每个买家的保证金总额

	// 网络混沌
	LossRate      float64
	DuplicateRate float64
	MaxDuplicate  int
	MinDelay      tcc.VTime
	MaxDelay      tcc.VTime

	// 崩溃注入
	CrashEnabled     bool
	CrashIntervalMin tcc.VTime // 每隔多久安排一次崩溃检查
	CrashIntervalMax tcc.VTime
	DownMin          tcc.VTime // 宕机持续时间
	DownMax          tcc.VTime

	// 可疑预留阈值：超过此时长仍未终结的 RESERVED 在网页标红
	SuspiciousAge tcc.VTime
}

func DefaultConfig() Config {
	return Config{
		Seed: 42, TxnCount: 160, BuyerCount: 10, SlotCount: 100, ParkingTotal: 30,
		MarginPerBuyer: 2000,

		LossRate: 0.08, DuplicateRate: 0.12, MaxDuplicate: 2,
		MinDelay: 5, MaxDelay: 120,

		CrashEnabled:     true,
		CrashIntervalMin: 600, CrashIntervalMax: 1800,
		DownMin: 80, DownMax: 500,

		SuspiciousAge: 4000,
	}
}
