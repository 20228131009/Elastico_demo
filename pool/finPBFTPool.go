package pool

import (
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/consensus/pbft"
	"sync"
)

type FinPBFTMsgPool struct {
	finPBFTMsgPool map[common.NodeID]pbft.FinPBFTMsg //NodeID做key值

	poolMutex sync.RWMutex
}

func NewFinPBFTMsgPool() *FinPBFTMsgPool {
	return &FinPBFTMsgPool{
		finPBFTMsgPool: make(map[common.NodeID]pbft.FinPBFTMsg),
	}
}

func (ry *FinPBFTMsgPool) AddRyMsg(ryMsg pbft.FinPBFTMsg) {
	ry.poolMutex.Lock()
	defer ry.poolMutex.Unlock()

	ry.finPBFTMsgPool[ryMsg.NodeID] = ryMsg

}

func (ry *FinPBFTMsgPool) DelRyMsg(nodeID common.NodeID) {
	ry.poolMutex.Lock()
	defer ry.poolMutex.Unlock()

	if _, ok := ry.finPBFTMsgPool[nodeID]; ok {
		delete(ry.finPBFTMsgPool, nodeID)
	}
}
func (ry *FinPBFTMsgPool) DelAllRyMsg() {
	ry.poolMutex.Lock()
	defer ry.poolMutex.Unlock()

	ry.finPBFTMsgPool = make(map[common.NodeID]pbft.FinPBFTMsg)
}

func (ry *FinPBFTMsgPool) GetRyMsgByClientID(nodeID common.NodeID) pbft.FinPBFTMsg {
	ry.poolMutex.RLock()
	defer ry.poolMutex.RUnlock()

	return ry.finPBFTMsgPool[nodeID]

}

func (ry *FinPBFTMsgPool) GetAllRyMsg() []pbft.FinPBFTMsg {
	ry.poolMutex.RLock()
	defer ry.poolMutex.RUnlock()

	result := make([]pbft.FinPBFTMsg, 0)
	for _, msg := range ry.finPBFTMsgPool {
		result = append(result, msg)
	}
	return result
}

func (ry *FinPBFTMsgPool) MsgNum() int {
	ry.poolMutex.RLock()
	defer ry.poolMutex.RUnlock()

	return len(ry.finPBFTMsgPool)
}
