package com

import (
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/crypto"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"crypto/ecdsa"
	"encoding/json"
)

type NodeInfo struct {
	NodeID   common.NodeID
	NodeName string
	NodeUrl  string
}

// 执行结果反馈到客户端的消息结构体
type ReplyMsg struct {
	ViewID    uint64 `json:"viewID"`
	Timestamp uint64 `json:"timestamp"`
	ClientID  string `json:"clientID"`
	ClientUrl string `json:"clientUrl"`

	ResultSet []ExcuteResult `json:"excuteResultSet"`
	NodeName  string         `json:"nodeName"`
	NodeID    common.NodeID  `json:"nodeID"`
	Signature []byte         `json:"signature"`
}

type ExcuteResult struct {
	NodeName  string      `json:"nodeID"`
	TimeStamp uint64      `json:"timeStamp"` // 交易关联的客户端请求的时间戳
	Result    string      `json:"result"`    // 交易ID
	Error     string      `json:"error"`
	Data      interface{} `json:"data,omitempty"` // 用于存储查询交易的结果数据
}

func (replyMsg *ReplyMsg) Hash() common.Hash {
	tempRMsg := *replyMsg
	tempRMsg.NodeID = common.NodeID{} // 不同副本节点的NodeID不一样,会导致哈希结果不同,因此不纳入哈希的计算中
	tempRMsg.NodeName = ""            // 理由同上
	tempRMsg.Signature = []byte{}

	summary, err := json.Marshal(&tempRMsg)
	if err != nil {
		loglogrus.Log.Warnf("[Consensus] Fail in ReplyMsg hash,err:%v\n", err)
	}

	rMsgHash := crypto.Sha3Hash(summary)

	return rMsgHash
}

func (replyMsg *ReplyMsg) DigitalSignature(prv *ecdsa.PrivateKey) []byte {

	msgHash := replyMsg.Hash()

	if signature, err := crypto.Sign(msgHash.Bytes(), prv); err != nil {
		loglogrus.Log.Warnf("[Consensus] 对ReplyMsg进行数字签名失败,err=%v\n", err)
		return nil
	} else {
		replyMsg.Signature = signature
		return signature
	}
}
