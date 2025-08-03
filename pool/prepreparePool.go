package pool

import (
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/consensus/pbft"
	"sync"
)

type PrePrepareMsgPool struct {
	PPMsgPool map[common.Hash]pbft.PrePrepareMsg //包含的交易的txID作为key

	poolMutex sync.RWMutex
}

func NewPPMsgPool() *PrePrepareMsgPool {
	return &PrePrepareMsgPool{
		PPMsgPool: make(map[common.Hash]pbft.PrePrepareMsg),
	}
}

func (ppmp *PrePrepareMsgPool) AddPPMsg(ppMsg pbft.PrePrepareMsg) {
	ppmp.poolMutex.Lock()
	defer ppmp.poolMutex.Unlock()

	ppmp.PPMsgPool[ppMsg.Block.BlockID] = ppMsg
}

func (ppmp *PrePrepareMsgPool) DelPPMsg(txID common.Hash) {
	ppmp.poolMutex.Lock()
	defer ppmp.poolMutex.Unlock()

	if _, ok := ppmp.PPMsgPool[txID]; ok {
		delete(ppmp.PPMsgPool, txID)
	}
}
func (ppmp *PrePrepareMsgPool) DelAllPPMsg() {
	ppmp.poolMutex.Lock()
	defer ppmp.poolMutex.Unlock()

	ppmp.PPMsgPool = make(map[common.Hash]pbft.PrePrepareMsg)
}

func (ppmp *PrePrepareMsgPool) MsgNum() int {
	ppmp.poolMutex.RLock()
	defer ppmp.poolMutex.RUnlock()

	return len(ppmp.PPMsgPool)
}

func (ppmp *PrePrepareMsgPool) GetPPMsgByDigest(txID common.Hash) pbft.PrePrepareMsg {
	ppmp.poolMutex.RLock()
	defer ppmp.poolMutex.RUnlock()

	return ppmp.PPMsgPool[txID]
}

func (ppmp *PrePrepareMsgPool) GetAllPPMsg() []pbft.PrePrepareMsg {
	ppmp.poolMutex.RLock()
	defer ppmp.poolMutex.RUnlock()

	result := make([]pbft.PrePrepareMsg, 0)
	for _, msg := range ppmp.PPMsgPool {
		result = append(result, msg)
	}
	return result
}
