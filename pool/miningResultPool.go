package pool

import (
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/consensus/pow"
	"sync"
)

type MiningResultPool struct {
	Pool map[common.NodeID]pow.MiningResultMsg

	poolMutex sync.RWMutex
}

func NewMiningResultPool() *MiningResultPool {
	return &MiningResultPool{
		Pool: make(map[common.NodeID]pow.MiningResultMsg),
	}
}

func (mrp *MiningResultPool) AddMiningResult(miningResult pow.MiningResultMsg) {
	mrp.poolMutex.Lock()
	defer mrp.poolMutex.Unlock()

	mrp.Pool[miningResult.NodeID] = miningResult

}

func (mrp *MiningResultPool) DelMiningResult(nodeID common.NodeID) {
	mrp.poolMutex.Lock()
	defer mrp.poolMutex.Unlock()

	if _, ok := mrp.Pool[nodeID]; ok {
		delete(mrp.Pool, nodeID)
	}
}
func (mrp *MiningResultPool) DelAllMiningResult() {
	mrp.poolMutex.Lock()
	defer mrp.poolMutex.Unlock()

	mrp.Pool = make(map[common.NodeID]pow.MiningResultMsg)
}

func (mrp *MiningResultPool) GetMiningResultByNodeID(nodeID common.NodeID) pow.MiningResultMsg {
	mrp.poolMutex.RLock()
	defer mrp.poolMutex.RUnlock()

	return mrp.Pool[nodeID]

}

func (mrp *MiningResultPool) GetAllMiningResult() []pow.MiningResultMsg {
	mrp.poolMutex.RLock()
	defer mrp.poolMutex.RUnlock()

	result := make([]pow.MiningResultMsg, 0)
	for _, msg := range mrp.Pool {
		result = append(result, msg)
		delete(mrp.Pool, msg.NodeID)
	}
	return result
}

func (mrp *MiningResultPool) MsgNum() int {
	mrp.poolMutex.RLock()
	defer mrp.poolMutex.RUnlock()

	return len(mrp.Pool)
}
