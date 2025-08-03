package block

import (
	"ELASTICO/Elastico/common"
	"time"
)

// 交易类型
const (
	TxTypeTransfer = 0 // 转账交易
	TxTypeQuery    = 1 // 查询交易
)

type Transaction struct {
	From        string      // 发送方
	To          string      // 接收方
	Value       uint64      // 交易金额
	TxID        common.Hash // 交易ID
	ClientID    string      // 客户端ID
	CallbackUrl string      // 回调URL
	Timestamp   uint64      // 交易时间戳
	Type        uint8       // 交易类型：0=转账交易，1=查询交易
}

// NewTransaction 创建一个新交易
func NewTransaction(from, to string, value uint64, clientID, callbackUrl string) *Transaction {
	timestamp := uint64(time.Now().Unix())
	tx := &Transaction{
		From:        from,
		To:          to,
		Value:       value,
		TxID:        common.Hash{},
		ClientID:    clientID,
		CallbackUrl: callbackUrl,
		Timestamp:   timestamp,
		Type:        TxTypeTransfer, // 默认为转账交易
	}
	return tx
}

// NewQueryTransaction 创建一个新的查询交易
func NewQueryTransaction(from string, clientID, callbackUrl string) *Transaction {
	timestamp := uint64(time.Now().Unix())
	tx := &Transaction{
		From:        from,
		To:          "",
		Value:       0,
		TxID:        common.Hash{},
		ClientID:    clientID,
		CallbackUrl: callbackUrl,
		Timestamp:   timestamp,
		Type:        TxTypeQuery, // 查询交易类型
	}
	return tx
}

// CalculateHash 计算交易的哈希值
// func (tx *Transaction) CalculateHash() string {
// 	data := fmt.Sprintf("%s|%s|%d|%s|%s|%d",
// 		tx.From, tx.To, tx.Value, tx.ClientID, tx.CallbackUrl, tx.Timestamp)
// 	hash := sha256.Sum256([]byte(data))
// 	return hex.EncodeToString(hash[:])
// }
