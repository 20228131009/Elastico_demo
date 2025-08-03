package pbft

import (
	"ELASTICO/Elastico/block"
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/crypto"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"crypto/ecdsa"
	"encoding/json"
)

// 客户端请求msg，封装了交易以及哈希
type RequestMsg struct {
	Tx     *block.Transaction `json:"tx"`
	TxHash common.Hash        `json:"txHash"`
}

func (requestMsg *RequestMsg) Hash() common.Hash {
	summary, err := json.Marshal(&requestMsg)
	if err != nil {
		loglogrus.Log.Warnf("[Consensus] Fail in RequestMsg hash,err:%v\n", err)
	}

	rMsgHash := crypto.Sha3Hash(summary)
	requestMsg.TxHash = rMsgHash
	requestMsg.Tx.TxID = rMsgHash

	return rMsgHash
}

// pbft中各节点完成pbft后,需要将完成pbft的区块信息发送给主节点,主节点将区块消息发送至最终共识组
type FinPBFTMsg struct {
	CommissionID uint64        `json:"commissionID"`
	NodeName     string        `json:"nodeName"`
	NodeID       common.NodeID `json:"nodeID"`
	BlockID      common.Hash   `json:"blockID"`
	Signature    []byte        `json:"signature"`
	Hashs        common.Hash   `json:"hashs"`
	FinalMsg     bool          `json:"finalMsg"` // 是否是最终共识消息
}

func (finPBFTMsg *FinPBFTMsg) Hash() common.Hash {
	summary, err := json.Marshal(&finPBFTMsg)
	if err != nil {
		loglogrus.Log.Warnf("[Consensus] Fail in FinPBFTMsg hash,err:%v\n", err)
	}

	finPBFTMsgHash := crypto.Sha3Hash(summary)
	finPBFTMsg.Hashs = finPBFTMsgHash
	return finPBFTMsgHash
}

func (finPBFTMsg *FinPBFTMsg) DigitalSignature(prv *ecdsa.PrivateKey) []byte {
	msgHash := finPBFTMsg.Hash()
	if signature, err := crypto.Sign(msgHash.Bytes(), prv); err != nil {
		loglogrus.Log.Warnf("[Consensus] 对FinPBFTMsg进行数字签名失败,err=%v\n", err)
		return nil
	} else {
		finPBFTMsg.Signature = signature
		return signature
	}
}

type PBFTBlock struct {
	CommissionID uint64        `json:"commissionID"`
	NodeName     string        `json:"nodeName"`
	NodeID       common.NodeID `json:"nodeID"`
	Block        *block.Block  `json:"block"`
}

type PrePrepareMsg struct {
	CommissionID uint64 `json:"commissionID"`
	FinalMsg     bool   `json:"finalMsg"` // 是否是最终共识消息
	// SequenceID int64  `json:"sequenceID"`

	NodeName string        `json:"nodeName"` // 区块签名方的NodeName
	NodeID   common.NodeID `json:"nodeID"`   // 区块签名方的NodeID
	Block    *block.Block  `json:"block"`    // RequestMsg中提取的信息组成交易 (TODO:为了提高TPS，这里应该改成交易集合)
}

type VoteMsg struct {
	MsgType      `json:"msgType"`
	CommissionID uint64 `json:"commissionID"`
	FinalMsg     bool   `json:"finalMsg"` // 是否是最终共识消息
	// SequenceID int64  `json:"sequenceID"`

	NodeName string        `json:"nodeName"`
	NodeID   common.NodeID `json:"nodeID"` // 交易签名方的NodeID
	Block    *block.Block  `json:"block"`
}

type MsgType int

const (
	PrepareMsg MsgType = iota
	CommitMsg
)
