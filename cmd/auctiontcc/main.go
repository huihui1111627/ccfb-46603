package main

import (
	"flag"
	"log"
	"net/http"

	"auctiontcc/sim"
	"auctiontcc/web"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP 监听地址")
	seed := flag.Int64("seed", 42, "仿真随机种子（固定种子可复现）")
	paced := flag.Bool("paced", true, "是否按虚拟节奏慢速演示（false 为全速跑完）")
	flag.Parse()

	cfg := sim.DefaultConfig()
	cfg.Seed = *seed
	engine := sim.NewEngine(cfg)
	if !*paced {
		engine.SetSpeed(0)
	} else {
		engine.SetSpeed(0.25) // 1 个虚拟毫秒 ≈ 0.25 真实毫秒，便于观察消息流动
	}

	// 后台驱动事件循环；网页可暂停/调速/手动崩溃节点
	go engine.RunBlocking()

	srv := web.NewServer(engine)
	log.Printf("花卉拍卖 TCC 分布式事务仿真已启动: http://localhost%s", *addr)
	log.Printf("种子=%d 成交单=%d 保证金买家=%d 货位=%d 车位=%d",
		cfg.Seed, cfg.TxnCount, cfg.BuyerCount, cfg.SlotCount, cfg.ParkingTotal)
	if err := http.ListenAndServe(*addr, srv.Routes()); err != nil {
		log.Fatal(err)
	}
}
