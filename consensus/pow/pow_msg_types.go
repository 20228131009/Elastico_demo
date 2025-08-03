package pow

import (
	"ELASTICO/Elastico/common"
	common2 "ELASTICO/Elastico/consensus/com"
	"ELASTICO/Elastico/crypto"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"crypto/ecdsa"
	"encoding/json"
)

type MiningResultMsg struct {
	NodeName  string
	NodeID    common.NodeID
	Nonce     string // 改为字符串类型，避免 JSON 序列化时的数值转换问题
	Signature []byte // 添加签名字段
}

// Hash 计算消息哈希，用于签名
func (msg *MiningResultMsg) Hash() common.Hash {
	// 创建临时消息，不包含签名
	tempMsg := MiningResultMsg{
		NodeName: msg.NodeName,
		NodeID:   msg.NodeID,
		Nonce:    msg.Nonce,
	}

	// 将消息序列化为JSON
	msgBytes, err := json.Marshal(tempMsg)
	if err != nil {
		loglogrus.Log.Warnf("[POW] MiningResultMsg哈希计算失败: %v", err)
		return common.Hash{}
	}

	// 计算哈希
	return crypto.Sha3Hash(msgBytes)
}

// DigitalSignature 对消息进行数字签名
func (msg *MiningResultMsg) DigitalSignature(prv *ecdsa.PrivateKey) []byte {
	msgHash := msg.Hash()

	signature, err := crypto.Sign(msgHash.Bytes(), prv)
	if err != nil {
		loglogrus.Log.Warnf("[POW] 对MiningResultMsg进行数字签名失败: %v", err)
		return nil
	}

	msg.Signature = signature
	return signature
}

type MiningResultMsgReply struct {
	CommissionID uint64
	Passed       bool
	NodeID       common.NodeID // 添加发送节点标识
	Signature    []byte        // 添加签名字段
}

// Hash 计算回复消息哈希，用于签名
func (reply *MiningResultMsgReply) Hash() common.Hash {
	// 创建临时消息，不包含签名
	tempReply := MiningResultMsgReply{
		CommissionID: reply.CommissionID,
		Passed:       reply.Passed,
		NodeID:       reply.NodeID,
	}

	// 将消息序列化为JSON
	msgBytes, err := json.Marshal(tempReply)
	if err != nil {
		loglogrus.Log.Warnf("[POW] MiningResultMsgReply哈希计算失败: %v", err)
		return common.Hash{}
	}

	// 计算哈希
	return crypto.Sha3Hash(msgBytes)
}

// DigitalSignature 对回复消息进行数字签名
func (reply *MiningResultMsgReply) DigitalSignature(prv *ecdsa.PrivateKey) []byte {
	msgHash := reply.Hash()

	signature, err := crypto.Sign(msgHash.Bytes(), prv)
	if err != nil {
		loglogrus.Log.Warnf("[POW] 对MiningResultMsgReply进行数字签名失败: %v", err)
		return nil
	}

	reply.Signature = signature
	return signature
}

type CommissionMenuMsg struct {
	NodeID                  common.NodeID
	CommissionNodes         map[uint64][]common2.NodeInfo //委员会节点信息
	InitCommissionID        uint64                        //目录委员会ID
	InitCommissionMainNode  common.NodeID                 //目录委员会主节点ID
	FinalCommissionID       uint64                        //最终委员会ID
	FinalCommissionMainNode common.NodeID                 //最终委员会主节点ID
	Signature               []byte                        // 添加签名字段
}

// Hash 计算委员会目录消息哈希，用于签名
func (menu *CommissionMenuMsg) Hash() common.Hash {
	// 创建临时消息，不包含签名
	tempMenu := CommissionMenuMsg{
		NodeID:                  menu.NodeID,
		CommissionNodes:         menu.CommissionNodes,
		InitCommissionID:        menu.InitCommissionID,
		InitCommissionMainNode:  menu.InitCommissionMainNode,
		FinalCommissionID:       menu.FinalCommissionID,
		FinalCommissionMainNode: menu.FinalCommissionMainNode,
	}

	// 将消息序列化为JSON
	msgBytes, err := json.Marshal(tempMenu)
	if err != nil {
		loglogrus.Log.Warnf("[POW] CommissionMenuMsg哈希计算失败: %v", err)
		return common.Hash{}
	}

	// 计算哈希
	return crypto.Sha3Hash(msgBytes)
}

// DigitalSignature 对委员会目录消息进行数字签名
func (menu *CommissionMenuMsg) DigitalSignature(prv *ecdsa.PrivateKey) []byte {
	msgHash := menu.Hash()

	signature, err := crypto.Sign(msgHash.Bytes(), prv)
	if err != nil {
		loglogrus.Log.Warnf("[POW] 对CommissionMenuMsg进行数字签名失败: %v", err)
		return nil
	}

	menu.Signature = signature
	return signature
}
