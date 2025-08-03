package block

import (
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/crypto"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"ELASTICO/Elastico/rlp"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"time"
)

// Block 定义区块结构
type Block struct {
	BlockID         common.Hash
	TimeStamp       uint64
	PreviousHash    common.Hash
	Root            string //仅在计算hash值时使用，不会存储真正的Root
	Height          uint64
	Transactions    []Transaction // 成功执行的交易
	FailedTxs       []Transaction // 执行失败的交易
	Votes           []Signature   // 每个节点收集到对同一个区块的 2*f 个不同的数字签名时,才会认可此区块,从而向其他节点发送commit。当在收到2*f个commit后才会决定执行区块内交易
	EpochRandomness uint64        // 用于PoW计算的随机数

}

type Signature []byte

// NewBlock 创建一个新区块实例
func NewBlock(prevHash common.Hash, transactions []Transaction, height uint64, epochRandomness uint64) *Block {
	block := &Block{
		Height:          height,
		TimeStamp:       uint64(time.Now().Unix()),
		PreviousHash:    prevHash,
		Transactions:    transactions,
		FailedTxs:       make([]Transaction, 0),
		Votes:           make([]Signature, 0),
		EpochRandomness: epochRandomness,
		Root:            "",
	}
	block.CalculateHash()
	return block
}

func NewPBFTBlock(prevHash common.Hash, transactions []Transaction, height uint64) *Block {
	block := &Block{
		Height:          height,
		TimeStamp:       uint64(time.Now().Unix()),
		PreviousHash:    prevHash,
		Transactions:    transactions,
		FailedTxs:       make([]Transaction, 0),
		Votes:           make([]Signature, 0),
		Root:            "",
		EpochRandomness: 0,
	}
	block.CalculateHash()
	return block
}

// CalculateHash 计算区块的哈希值
func (b *Block) CalculateHash() common.Hash {
	type TempBlock struct {
		BlockID         common.Hash
		TimeStamp       uint64
		PreviousHash    common.Hash
		Root            string
		Height          uint64
		Transactions    []Transaction
		FailedTxs       []Transaction
		Votes           []Signature
		EpochRandomness uint64
	}

	tempBlock := TempBlock{
		BlockID:         common.Hash{},
		TimeStamp:       uint64(b.TimeStamp),
		PreviousHash:    b.PreviousHash,
		Root:            getMerkleRoot(b.Transactions),
		Height:          uint64(b.Height),
		Transactions:    b.Transactions,
		FailedTxs:       b.FailedTxs,
		Votes:           []Signature{},
		EpochRandomness: uint64(b.EpochRandomness),
	}

	summary, err := rlp.EncodeToBytes(&tempBlock)
	if err != nil {
		loglogrus.Log.Warnf("[Block] 对区块Block进行rlp编码失败,err=%v\n", err)
		return common.Hash{}
	}

	b.BlockID = crypto.Sha3Hash(summary)
	loglogrus.Log.Infof("计算区块的哈希值为(%s)\n", b.BlockID.Hex())
	return b.BlockID
}

func (b *Block) DigitalSignature(msgHash common.Hash, prv *ecdsa.PrivateKey) []byte {
	if signature, err := crypto.Sign(msgHash.Bytes(), prv); err != nil {
		loglogrus.Log.Warnf("[Block] 对区块Block进行数字签名失败,err=%v\n", err)
		return nil
	} else {
		b.Votes = append(b.Votes, signature)
		return signature
	}
}

// AddFailedTransaction 添加失败的交易
func (b *Block) AddFailedTransaction(tx Transaction) {
	b.FailedTxs = append(b.FailedTxs, tx)
}

// GetAllTransactions 获取所有交易（成功+失败）
func (b *Block) GetAllTransactions() []Transaction {
	allTxs := make([]Transaction, 0, len(b.Transactions)+len(b.FailedTxs))
	allTxs = append(allTxs, b.Transactions...)
	allTxs = append(allTxs, b.FailedTxs...)
	return allTxs
}

func getMerkleRoot(transactions []Transaction) string {
	if len(transactions) == 0 {
		return ""
	}

	var hashes [][]byte

	// 对每笔交易进行哈希
	for _, tx := range transactions {
		txData := tx.From + tx.To + strconv.FormatUint(tx.Value, 10) + tx.TxID.Hex() // 包含交易ID
		hash := sha256.Sum256([]byte(txData))
		hashes = append(hashes, hash[:])
	}

	// 构建 Merkle 树
	for len(hashes) > 1 {
		var newLevel [][]byte

		for i := 0; i < len(hashes); i += 2 {
			if i+1 == len(hashes) {
				hashes = append(hashes, hashes[i])
			}
			combined := append(hashes[i], hashes[i+1]...)
			newHash := sha256.Sum256(combined)
			newLevel = append(newLevel, newHash[:])
		}

		hashes = newLevel
	}

	return hex.EncodeToString(hashes[0])
}

// GenerateGenesisBlock 生成创世区块
func GenerateGenesisBlock() *Block {
	// 创建固定不变的创世交易
	genesisTx := Transaction{
		From:        "Genesis",
		To:          "System",
		Value:       0,
		ClientID:    "system",
		CallbackUrl: "",
		Timestamp:   0, // 固定时间戳
	}

	// 固定时间戳（Unix纪元）
	fixedTimestamp := time.Unix(0, 0).Unix()

	block := Block{
		Height:       0,
		BlockID:      common.Hash{},
		TimeStamp:    uint64(fixedTimestamp),
		PreviousHash: common.Hash{},
		Transactions: []Transaction{genesisTx},
		FailedTxs:    make([]Transaction, 0),
		Root:         "0000genesisblockhash", // 固定root头
	}
	block.EpochRandomness = 20250710
	block.CalculateHash()
	return &block
}
