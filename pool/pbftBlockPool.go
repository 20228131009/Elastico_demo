package pool

import (
	"ELASTICO/Elastico/consensus/pbft"
	"sync"
)

type PBFTBlockPool struct {
	pbftBlockPool map[uint64]pbft.PBFTBlock //NodeID做key值

	poolMutex sync.RWMutex
}

func NewPBFTBlockPool() *PBFTBlockPool {
	return &PBFTBlockPool{
		pbftBlockPool: make(map[uint64]pbft.PBFTBlock),
	}
}

func (ry *PBFTBlockPool) AddRyMsg(ryMsg pbft.PBFTBlock) {
	ry.poolMutex.Lock()
	defer ry.poolMutex.Unlock()

	ry.pbftBlockPool[ryMsg.CommissionID] = ryMsg

}

func (ry *PBFTBlockPool) DelRyMsg(commissionID uint64) {
	ry.poolMutex.Lock()
	defer ry.poolMutex.Unlock()

	if _, ok := ry.pbftBlockPool[commissionID]; ok {
		delete(ry.pbftBlockPool, commissionID)
	}
}
func (ry *PBFTBlockPool) DelAllRyMsg() {
	ry.poolMutex.Lock()
	defer ry.poolMutex.Unlock()

	ry.pbftBlockPool = make(map[uint64]pbft.PBFTBlock)
}

func (ry *PBFTBlockPool) GetRyMsgByClientID(commissionID uint64) pbft.PBFTBlock {
	ry.poolMutex.RLock()
	defer ry.poolMutex.RUnlock()

	return ry.pbftBlockPool[commissionID]

}

func (ry *PBFTBlockPool) GetAllRyMsg() []pbft.PBFTBlock {
	ry.poolMutex.RLock()
	defer ry.poolMutex.RUnlock()

	result := make([]pbft.PBFTBlock, 0)
	for _, msg := range ry.pbftBlockPool {
		result = append(result, msg)
	}
	return result
}

func (ry *PBFTBlockPool) MsgNum() int {
	ry.poolMutex.RLock()
	defer ry.poolMutex.RUnlock()

	return len(ry.pbftBlockPool)
}
