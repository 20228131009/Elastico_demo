package final

import (
	"ELASTICO/Elastico/block"
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/consensus/pbft"
	"ELASTICO/Elastico/crypto"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"encoding/binary"
	"sort"
	"time"
)

// FinalConsensus 最终共识处理器
type FinalConsensus struct {
	CommissionBlocks map[uint64]*pbft.PBFTBlock // 各委员会的区块
	WorldState       *block.WorldState          // 世界状态
}

// NewFinalConsensus 创建最终共识处理器
func NewFinalConsensus(worldState *block.WorldState) *FinalConsensus {
	return &FinalConsensus{
		CommissionBlocks: make(map[uint64]*pbft.PBFTBlock),
		WorldState:       worldState,
	}
}

// AddCommissionBlock 添加委员会区块
func (fc *FinalConsensus) AddCommissionBlock(commissionID uint64, pbftBlock *pbft.PBFTBlock) {
	fc.CommissionBlocks[commissionID] = pbftBlock
}

// ValidateCommissionBlock 验证委员会区块
func (fc *FinalConsensus) ValidateCommissionBlock(pbftBlock *pbft.PBFTBlock) bool {
	// 验证区块签名
	if pbftBlock.Block == nil {
		loglogrus.Log.Errorf("PBFTBlock中的Block为空")
		return false
	}

	// 验证区块内容
	// 这里可以添加更多验证逻辑

	return true
}

// MergeFinalBlock 合并最终区块
func (fc *FinalConsensus) MergeFinalBlock(prevHash common.Hash, height uint64) *block.Block {
	// 1. 收集所有交易
	var allTransactions []block.Transaction
	for _, pbftBlock := range fc.CommissionBlocks {
		if pbftBlock.Block != nil {
			allTransactions = append(allTransactions, pbftBlock.Block.Transactions...)
		}
	}

	// 2. 去重交易
	txMap := make(map[string]block.Transaction)
	for _, tx := range allTransactions {
		txID := tx.TxID.Hex() // 使用交易ID的十六进制表示作为唯一标识
		if _, exists := txMap[txID]; !exists {
			txMap[txID] = tx
		}
	}

	// 将去重后的交易转换回切片
	var uniqueTransactions []block.Transaction
	for _, tx := range txMap {
		uniqueTransactions = append(uniqueTransactions, tx)
	}

	// 3. 按时间戳排序
	sort.Slice(uniqueTransactions, func(i, j int) bool {
		return uniqueTransactions[i].Timestamp < uniqueTransactions[j].Timestamp
	})

	// 4. 模拟交易执行，区分成功和失败的交易
	var successTxs []block.Transaction
	var failedTxs []block.Transaction

	worldState := fc.WorldState.Clone() // 克隆当前世界状态进行模拟

	// 在模拟交易执行前打印世界状态
	loglogrus.Log.Infof("======== 最终共识模拟交易执行前的世界状态 ========")
	worldState.PrintWorldState()
	loglogrus.Log.Infof("待执行交易数量: %d", len(uniqueTransactions))
	loglogrus.Log.Infof("=================================================")

	for _, tx := range uniqueTransactions {
		if fc.simulateTransaction(&tx, worldState) {
			successTxs = append(successTxs, tx)
		} else {
			failedTxs = append(failedTxs, tx)
		}
	}

	// 模拟交易执行后打印世界状态
	loglogrus.Log.Infof("======== 最终共识模拟交易执行后的世界状态 ========")
	worldState.PrintWorldState()
	loglogrus.Log.Infof("成功交易: %d, 失败交易: %d", len(successTxs), len(failedTxs))
	loglogrus.Log.Infof("=================================================")

	// 5. 生成新的EpochRandomness
	epochRandomness := fc.GenerateEpochRandomness(successTxs)

	// 6. 创建最终区块
	finalBlock := block.NewBlock(prevHash, successTxs, height, epochRandomness)
	finalBlock.FailedTxs = failedTxs

	// 7. 计算区块哈希
	finalBlock.BlockID = finalBlock.CalculateHash()

	loglogrus.Log.Infof("合并最终区块完成，原始交易: %d, 去重后: %d, 成功交易: %d, 失败交易: %d",
		len(allTransactions), len(uniqueTransactions), len(successTxs), len(failedTxs))

	return finalBlock
}

// simulateTransaction 模拟交易执行
func (fc *FinalConsensus) simulateTransaction(tx *block.Transaction, worldState *block.WorldState) bool {
	// 处理查询交易
	if tx.Type == block.TxTypeQuery {
		// 查询交易总是成功
		return true
	}

	// 处理普通转账交易
	fromAccount := worldState.GetAccount(tx.From)
	if fromAccount == nil {
		loglogrus.Log.Warnf("[FinalConsensus] 交易失败: 发送方账户 %s 不存在", tx.From)
		return false
	}

	if fromAccount.Balance < tx.Value {
		loglogrus.Log.Warnf("[FinalConsensus] 交易失败: 发送方账户 %s 余额不足, 当前余额: %d, 需要: %d",
			tx.From, fromAccount.Balance, tx.Value)
		return false
	}

	return worldState.ApplyTransaction(tx)
}

// GetAllCommissionIDs 获取所有委员会ID
func (fc *FinalConsensus) GetAllCommissionIDs() []uint64 {
	var ids []uint64
	for id := range fc.CommissionBlocks {
		ids = append(ids, id)
	}
	return ids
}

// IsAllCommissionsCollected 检查是否收集了所有委员会的区块
func (fc *FinalConsensus) IsAllCommissionsCollected(totalCommissions int) bool {
	return len(fc.CommissionBlocks) >= totalCommissions
}

// GenerateEpochRandomness 根据交易哈希生成新的随机数
func (fc *FinalConsensus) GenerateEpochRandomness(transactions []block.Transaction) uint64 {
	if len(transactions) == 0 {
		// 如果没有交易，使用当前时间戳作为随机种子
		return uint64(time.Now().UnixNano())
	}

	// 1. 收集所有交易的哈希
	var txHashes []common.Hash
	for _, tx := range transactions {
		txHash := tx.TxID
		txHashes = append(txHashes, txHash)
	}

	// 2. 对哈希进行排序，确保结果一致性
	sort.Slice(txHashes, func(i, j int) bool {
		return txHashes[i].Hex() < txHashes[j].Hex()
	})

	// 3. 将所有哈希连接起来
	var combinedHash []byte
	for _, hash := range txHashes {
		combinedHash = append(combinedHash, hash.Bytes()...)
	}

	// 4. 对连接后的哈希再次计算哈希
	finalHash := crypto.Sha3Hash(combinedHash)

	// 5. 将哈希转换为int64
	// 取哈希的前8个字节转换为int64
	randomBytes := finalHash.Bytes()[:8]
	randomValue := binary.BigEndian.Uint64(randomBytes)

	// 确保返回值为正数
	return uint64(randomValue & 0x7FFFFFFFFFFFFFFF)
}
