package block

import (
	"ELASTICO/Elastico/common"
	"fmt"
	"time"
)

const (
	MinAccumulatedTx = 1
)

var (
	MaxWaitingTx = 10 * time.Second
)

type TransactionCallback func(tx *Transaction, success bool, data interface{})

type Blockchain struct {
	Blocks              map[uint64]*Block
	BlocksByHash        map[common.Hash]*Block
	PendingTransactions []Transaction
	// 移除重复的账户存储
	// Accounts                     map[string]*Account
	// AddresstoName                map[string]string
	NameToAddress                map[string]string // 保留名称到地址的映射
	MaxTransactionAmountPerBlock int
	TimeoutDuration              time.Duration
	LastTransactionTime          time.Time
	//回调
	OnTransactionExecuted TransactionCallback
	//辅助变量
	Height     uint64
	PrevHash   common.Hash
	WorldState *WorldState // 使用单一的世界状态
}

// 初始化链
func NewBlockchain(initialBalances map[string]uint64) *Blockchain {
	blockchain := &Blockchain{
		Blocks:              make(map[uint64]*Block),
		BlocksByHash:        make(map[common.Hash]*Block),
		PendingTransactions: []Transaction{},
		// 移除重复的账户存储
		// Accounts:                     make(map[string]*Account),
		// AddresstoName:                make(map[string]string),
		NameToAddress:                make(map[string]string),
		MaxTransactionAmountPerBlock: MinAccumulatedTx,
		TimeoutDuration:              MaxWaitingTx,
		LastTransactionTime:          time.Now(),
		Height:                       0,
		WorldState:                   NewWorldState(),
	}

	// 初始化账户
	blockchain.initializeAccounts(initialBalances)

	// 创建创世区块
	genesisBlock := GenerateGenesisBlock()
	blockchain.AppendNewBlock(genesisBlock)

	fmt.Println("Blockchain initialized with genesis block")
	return blockchain
}

// 重置世界状态
func (bc *Blockchain) initializeAccounts(initialBalances map[string]uint64) {
	fmt.Println("=========================================")
	fmt.Println("          账户初始化信息               ")
	fmt.Println("=========================================")

	if len(initialBalances) == 0 {
		fmt.Println("警告: 未提供初始账户余额，所有账户都将从零开始")
	}

	for name, balance := range initialBalances {
		address := GenerateDeterministicAddress(name)
		account := &Account{
			Address: address,
			Balance: balance,
			Nonce:   0,
			Storage: make(map[string]string),
		}
		// 移除对bc.Accounts的引用
		// bc.Accounts[name] = account
		// bc.AddresstoName[address] = name
		bc.NameToAddress[name] = address
		bc.WorldState.SetAccount(address, account)

		fmt.Printf("初始化账户: %s\n", name)
		fmt.Printf("  地址: %s\n", address)
		fmt.Printf("  初始余额: %d\n", balance)
		fmt.Println("-----------------------------------------")
	}

	fmt.Println("=========================================")
}

// 添加辅助方法，通过名称获取账户
func (bc *Blockchain) GetAccountByName(name string) *Account {
	address, exists := bc.NameToAddress[name]
	if !exists {
		return nil
	}
	return bc.WorldState.GetAccount(address)
}

// 添加辅助方法，通过地址获取账户
func (bc *Blockchain) GetAccountByAddress(address string) *Account {
	return bc.WorldState.GetAccount(address)
}

// 添加辅助方法，获取账户名称
func (bc *Blockchain) GetAccountName(address string) string {
	for name, addr := range bc.NameToAddress {
		if addr == address {
			return name
		}
	}
	return ""
}

// 处理交易,将交易添加到pendingTransactions中
// func (bc *Blockchain) SendTransaction(tx Transaction) {
// 	from_account, ok := bc.Accounts[tx.From]
// 	if !ok {
// 		fmt.Printf("Error: Account %s not found\n", tx.From)
// 		return
// 	}

// 	_, ok = bc.Accounts[tx.To]
// 	if !ok {
// 		fmt.Printf("Error: Account %s not found\n", tx.To)
// 		return
// 	}

// 	if from_account.Balance < tx.Value {
// 		fmt.Printf("Error: Account %s has insufficient funds\n", tx.From)
// 		return
// 	}

// 	bc.PendingTransactions = append(bc.PendingTransactions, tx)
// 	// bc.LastTransactionTime = time.Now()
// 	fmt.Printf("Transaction added: %s -> %s (%d)\n", tx.From, tx.To, tx.Value)
// }

// 接收到新区块时的处理
func (bc *Blockchain) OnNewBlockReceived(newBlock *Block) bool {

	if !bc.CheckValid(newBlock) {
		fmt.Println("New block is invalid, not adding to chain")
		return false
	}

	// 首先添加新区块
	bc.AppendNewBlock(newBlock)
	return true
}

// 添加块
func (bc *Blockchain) AppendNewBlock(newBlock *Block) {
	// 检查是否已存在
	if _, exists := bc.BlocksByHash[newBlock.BlockID]; exists {
		return
	}

	// 添加到区块高度索引
	height := newBlock.Height
	if _, exists := bc.Blocks[height]; !exists {
		bc.Blocks[height] = &Block{}
	}
	bc.Blocks[height] = newBlock
	bc.BlocksByHash[newBlock.BlockID] = newBlock
	bc.Height = height
	bc.PrevHash = newBlock.BlockID
	// 如果是创世区块直接返回
	if height == 0 {
		return
	}

	// 运行新块
	bc.applyNewBlockTransactions(newBlock)
}

// 运行新块
func (bc *Blockchain) applyNewBlockTransactions(newBlock *Block) {
	// 克隆当前世界状态进行模拟
	tempWorldState := bc.WorldState.Clone()

	// 打印执行交易前的世界状态
	fmt.Println("=========================================")
	fmt.Printf("执行区块 %d 前的世界状态:\n", newBlock.Height)
	fmt.Println("=========================================")
	tempWorldState.PrintWorldState()
	fmt.Printf("区块 %d 中包含 %d 笔交易待执行\n", newBlock.Height, len(newBlock.Transactions))
	fmt.Println("=========================================")

	for _, tx := range newBlock.Transactions {
		// 处理查询交易
		if tx.Type == TxTypeQuery {
			// 获取账户信息
			accounts := tempWorldState.ProcessQueryTransaction(&tx)

			// 调用查询回调
			if bc.OnTransactionExecuted != nil {
				bc.OnTransactionExecuted(&tx, true, accounts)
			}
			continue
		}

		// 处理普通转账交易
		success := tempWorldState.ApplyTransaction(&tx)

		if success {
			// 调用交易执行回调（成功）
			if bc.OnTransactionExecuted != nil {
				bc.OnTransactionExecuted(&tx, true, nil)
			}
		} else {
			// 交易失败，添加到失败交易列表
			newBlock.AddFailedTransaction(tx)

			// 调用交易执行回调（失败）
			if bc.OnTransactionExecuted != nil {
				bc.OnTransactionExecuted(&tx, false, nil)
			}
		}
	}

	// 同样处理失败的交易列表中的交易回调
	for _, tx := range newBlock.FailedTxs {
		// 对于已经标记为失败的交易，直接调用失败回调
		if bc.OnTransactionExecuted != nil {
			bc.OnTransactionExecuted(&tx, false, nil)
		}
	}

	// 打印执行交易后的世界状态
	fmt.Println("=========================================")
	fmt.Printf("执行区块 %d 后的世界状态:\n", newBlock.Height)
	fmt.Println("=========================================")
	tempWorldState.PrintWorldState()
	fmt.Println("=========================================")

	// 更新区块链的世界状态
	bc.WorldState = tempWorldState
}

// 验证区块
func (bc *Blockchain) CheckValid(newBlock *Block) bool {
	// 添加空值检查
	if bc == nil || newBlock == nil {
		fmt.Println("CheckValid: nil blockchain or block")
		return false
	}

	// 检查BlocksByHash是否初始化
	if bc.BlocksByHash == nil {
		fmt.Println("CheckValid: BlocksByHash map not initialized")
		return false
	}

	// 如果是创世区块，直接返回 true
	if newBlock.Height == 0 {
		return true
	}

	// 通过 PreviousHash 查找父区块
	parentBlock, exists := bc.BlocksByHash[newBlock.PreviousHash]
	if !exists {
		fmt.Printf("Parent block not found for block %d with prevHash %s\n", newBlock.Height, newBlock.PreviousHash)
		return false
	}

	// 检查新区块的高度是否为父区块高度+1
	if newBlock.Height != parentBlock.Height+1 {
		fmt.Printf("Invalid block height! Expected %d but got %d.\n", parentBlock.Height+1, newBlock.Height)
		return false
	}

	// 检查新区块的 PreviousHash 是否等于父区块的 Hash
	if newBlock.PreviousHash != parentBlock.BlockID {
		fmt.Printf("Invalid PreviousHash! Expected %s but got %s.\n", parentBlock.BlockID, newBlock.PreviousHash)
		return false
	}

	// 计算区块哈希并验证
	calculatedHash := newBlock.CalculateHash()
	if newBlock.BlockID != calculatedHash {
		fmt.Printf("Invalid hash! Expected %s but got %s.\n", calculatedHash, newBlock.BlockID)
		return false
	}

	return true
}

// 打印块
func (bc *Blockchain) Print() {
	fmt.Println("=====================================")
	fmt.Println("      BLOCKCHAIN (LONGEST CHAIN)     ")
	fmt.Println("=====================================")

	// 从最长链末端开始回溯收集区块
	var longestChain []*Block
	current := bc.Blocks[bc.Height]
	for current != nil {
		longestChain = append([]*Block{current}, longestChain...) // 添加到前面，使创世块在前
		if current.Height == 0 {
			break
		}
		parent, exists := bc.BlocksByHash[current.PreviousHash]
		if !exists {
			break
		}
		current = parent
	}

	// 打印最长链上的所有区块
	for i, block := range longestChain {
		fmt.Printf("\nBlock %d/%d (Height %d):\n", i+1, len(longestChain), block.Height)
		fmt.Printf("  Height:        %d\n", block.Height)
		fmt.Printf("  Timestamp:    %d (%s)\n", block.TimeStamp, time.Unix(int64(block.TimeStamp), 0).Format(time.RFC3339))
		fmt.Printf("  PreviousHash: %s\n", block.PreviousHash)
		fmt.Printf("  Hash:         %s\n", block.BlockID)
		fmt.Printf("  EpochRandomness:        %d\n", block.EpochRandomness)

		// 打印交易
		fmt.Printf("  Transactions (%d):\n", len(block.Transactions))
		for j, tx := range block.Transactions {
			// 获取名称（如果有）
			fromName := bc.GetAccountName(tx.From)
			toName := bc.GetAccountName(tx.To)

			fromLabel := tx.From
			if fromName != "" {
				fromLabel = fromName + " (" + tx.From + ")"
			}

			toLabel := tx.To
			if toName != "" {
				toLabel = toName + " (" + tx.To + ")"
			}

			fmt.Printf("    %d. %s -> %s: %d\n", j+1, fromLabel, toLabel, tx.Value)
			fmt.Printf("        TxID:      %s\n", tx.TxID)
			fmt.Printf("        ClientID:  %s\n", tx.ClientID)
			if tx.CallbackUrl != "" {
				fmt.Printf("        Callback:  %s\n", tx.CallbackUrl)
			}
			fmt.Printf("        Timestamp: %d (%s)\n", tx.Timestamp, time.Unix(int64(tx.Timestamp), 0).Format(time.RFC3339))
		}

		// 如果不是最后一个区块，添加分隔线
		if i < len(longestChain)-1 {
			fmt.Println("\n  ↓")
		}
	}

	fmt.Println("\n=====================================")
	fmt.Printf("Chain Length: %d blocks\n", len(longestChain))
	fmt.Println("=====================================")
}

// PrintWorldState 输出世界状态（所有账户的余额）
func (bc *Blockchain) PrintWorldState() {
	fmt.Println("=====================================")
	fmt.Println("          WORLD STATE               ")
	fmt.Println("=====================================")

	// 获取所有账户
	accounts := bc.WorldState.GetAllAccounts()

	// 打印账户名称映射
	fmt.Println("\nAccount Names:")
	for name, address := range bc.NameToAddress {
		fmt.Printf("  %s: %s\n", name, address)
	}

	// 打印账户余额
	fmt.Println("\nAccount Balances:")
	total := uint64(0)
	for address, account := range accounts {
		name := bc.GetAccountName(address)
		if name != "" {
			fmt.Printf("  %s (%s): %d\n", name, address, account.Balance)
		} else {
			fmt.Printf("  %s: %d\n", address, account.Balance)
		}
		total += account.Balance
	}

	fmt.Println("\nSummary:")
	fmt.Printf("  Total Accounts: %d\n", len(accounts))
	fmt.Printf("  Total Balance:  %d\n", total)
	fmt.Println("=====================================")
}
