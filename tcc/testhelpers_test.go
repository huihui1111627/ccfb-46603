package tcc

// newCoordEnv 组装协调者 + 三个参与方的全链路环境，可自定义网络混沌参数。
func newCoordEnv(seed int64, cfg ChaosConfig) (*Scheduler, *Store, *ChaosNetwork, *Coordinator, *Participant, *Participant, *Participant) {
	sched := NewScheduler()
	store := NewStore()
	net := NewChaosNetwork(sched, seed, cfg)
	margin := NewParticipant("margin-svc", KindMargin, store, sched, net)
	cargo := NewParticipant("cargo-svc", KindCargo, store, sched, net)
	parking := NewParticipant("parking-svc", KindParking, store, sched, net)
	coord := NewCoordinator(store, sched, net, map[ServiceKind]string{
		KindMargin: margin.Name(), KindCargo: cargo.Name(), KindParking: parking.Name(),
	})
	net.Attach(margin)
	net.Attach(cargo)
	net.Attach(parking)
	net.Attach(coord)
	store.InitMargin("B1", 1000)
	store.InitSlot("S01")
	store.InitSlot("S02")
	store.InitParking("PARK", 6)
	return sched, store, net, coord, margin, cargo, parking
}

func drain(sched *Scheduler, maxSteps int) {
	for i := 0; i < maxSteps && sched.RunNext(); i++ {
	}
}
