package pool

import (
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/consensus/pow"
	"sync"
)

type CommissionMenuPool struct {
	Pool map[common.NodeID]pow.CommissionMenuMsg

	poolMutex sync.RWMutex
}

func NewCommissionMenuPool() *CommissionMenuPool {
	return &CommissionMenuPool{
		Pool: make(map[common.NodeID]pow.CommissionMenuMsg),
	}
}

func (mrp *CommissionMenuPool) AddCommissionMenu(commissionMenu pow.CommissionMenuMsg) {
	mrp.poolMutex.Lock()
	defer mrp.poolMutex.Unlock()

	mrp.Pool[commissionMenu.NodeID] = commissionMenu

}

func (mrp *CommissionMenuPool) DelCommissionMenu(nodeID common.NodeID) {
	mrp.poolMutex.Lock()
	defer mrp.poolMutex.Unlock()

	if _, ok := mrp.Pool[nodeID]; ok {
		delete(mrp.Pool, nodeID)
	}
}
func (mrp *CommissionMenuPool) DelAllCommissionMenu() {
	mrp.poolMutex.Lock()
	defer mrp.poolMutex.Unlock()

	mrp.Pool = make(map[common.NodeID]pow.CommissionMenuMsg)
}

func (mrp *CommissionMenuPool) GetCommissionMenuByNodeID(nodeID common.NodeID) pow.CommissionMenuMsg {
	mrp.poolMutex.RLock()
	defer mrp.poolMutex.RUnlock()

	return mrp.Pool[nodeID]

}

func (mrp *CommissionMenuPool) GetAllCommissionMenu() []pow.CommissionMenuMsg {
	mrp.poolMutex.RLock()
	defer mrp.poolMutex.RUnlock()

	result := make([]pow.CommissionMenuMsg, 0)
	for _, msg := range mrp.Pool {
		result = append(result, msg)
	}
	return result
}

func (mrp *CommissionMenuPool) MsgNum() int {
	mrp.poolMutex.RLock()
	defer mrp.poolMutex.RUnlock()

	return len(mrp.Pool)
}
