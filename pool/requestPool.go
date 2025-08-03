package pool

import (
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/consensus/pbft"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"fmt"
	"sync"
)

type RequestMsgPool struct {
	ReqMsgPool map[common.Hash]pbft.RequestMsg // request请求的哈希值作为key

	poolMutex sync.RWMutex
}

func NewReqMsgPool() *RequestMsgPool {
	return &RequestMsgPool{
		ReqMsgPool: make(map[common.Hash]pbft.RequestMsg),
	}
}

func (rmp *RequestMsgPool) AddReqMsg(reqMsg pbft.RequestMsg) {
	rmp.poolMutex.Lock()
	defer rmp.poolMutex.Unlock()
	loglogrus.Log.Infof("[RequestMsgPool] 添加RequestMsg, TxHash: %s", reqMsg.TxHash.Hex())

	rmp.ReqMsgPool[reqMsg.TxHash] = reqMsg

}

func (rmp *RequestMsgPool) DelReqMsg(hash common.Hash) {
	rmp.poolMutex.Lock()
	defer rmp.poolMutex.Unlock()

	if _, ok := rmp.ReqMsgPool[hash]; ok {
		delete(rmp.ReqMsgPool, hash)
	}
}

func (rmp *RequestMsgPool) GetReqMsgByClientID(hash common.Hash) pbft.RequestMsg {
	rmp.poolMutex.RLock()
	defer rmp.poolMutex.RUnlock()

	if result, ok := rmp.ReqMsgPool[hash]; ok {
		return result
	} else {
		fmt.Println("该Msg不存在。。。。。。。。。。。")
	}
	return pbft.RequestMsg{}

}

func (rmp *RequestMsgPool) GetAllReqMsg() []pbft.RequestMsg {
	rmp.poolMutex.RLock()
	defer rmp.poolMutex.RUnlock()

	result := make([]pbft.RequestMsg, 0)
	for _, msg := range rmp.ReqMsgPool {
		result = append(result, msg)
		delete(rmp.ReqMsgPool, msg.TxHash)
	}
	return result
}

func (rmp *RequestMsgPool) MsgNum() int {
	rmp.poolMutex.RLock()
	defer rmp.poolMutex.RUnlock()

	return len(rmp.ReqMsgPool)
}
