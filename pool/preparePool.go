package pool

import (
	"ELASTICO/Elastico/consensus/pbft"
	"sync"
)

type PrepareMsgPool struct {
	PreMsgPool map[string]pbft.VoteMsg //PrepareMsg中包含的交易的txID作为key

	poolMutex sync.RWMutex
}

func NewPreMsgPool() *PrepareMsgPool {
	return &PrepareMsgPool{
		PreMsgPool: make(map[string]pbft.VoteMsg),
	}
}

func (pmp *PrepareMsgPool) AddPreMsg(preMsg pbft.VoteMsg) {
	pmp.poolMutex.Lock()
	defer pmp.poolMutex.Unlock()

	pmp.PreMsgPool[preMsg.NodeName] = preMsg
}

func (pmp *PrepareMsgPool) DelPreMsg(nodeName string) {
	pmp.poolMutex.Lock()
	defer pmp.poolMutex.Unlock()

	if _, ok := pmp.PreMsgPool[nodeName]; ok {
		delete(pmp.PreMsgPool, nodeName)
	}
}

func (pmp *PrepareMsgPool) DelAllPreMsg() {
	pmp.poolMutex.Lock()
	defer pmp.poolMutex.Unlock()

	pmp.PreMsgPool = make(map[string]pbft.VoteMsg)
}

func (pmp *PrepareMsgPool) MsgNum() int {
	pmp.poolMutex.RLock()
	defer pmp.poolMutex.RUnlock()
	return len(pmp.PreMsgPool)
}

func (pmp *PrepareMsgPool) GetPreMsgByDigest(nodeName string) pbft.VoteMsg {
	pmp.poolMutex.RLock()
	defer pmp.poolMutex.RUnlock()

	return pmp.PreMsgPool[nodeName]
}

func (pmp *PrepareMsgPool) GetAllPreMsg() []pbft.VoteMsg {
	pmp.poolMutex.RLock()
	defer pmp.poolMutex.RUnlock()

	result := make([]pbft.VoteMsg, 0)

	for _, msg := range pmp.PreMsgPool {
		result = append(result, msg)
		//fmt.Printf("消息池保存的PrepareMsg --- Digest: %s, SequenceID: %d NodeID: %s \n", msg.Digest, msg.SequenceID, msg.NodeID)
	}

	return result
}
