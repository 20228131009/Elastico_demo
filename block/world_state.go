package block

import (
	"fmt"
	"sort"
	"sync"
)

// WorldState 表示区块链的世界状态
type WorldState struct {
	Accounts map[string]*Account // 账户状态映射表
	mutex    sync.RWMutex        // 读写锁，保护并发访问
}

// NewWorldState 创建新的世界状态
func NewWorldState() *WorldState {
	return &WorldState{
		Accounts: make(map[string]*Account),
	}
}

// GetAccount 获取账户状态
func (ws *WorldState) GetAccount(address string) *Account {
	ws.mutex.RLock()
	defer ws.mutex.RUnlock()

	account, exists := ws.Accounts[address]
	if !exists {
		return nil
	}
	return account
}

// SetAccount 设置账户状态
func (ws *WorldState) SetAccount(address string, account *Account) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()

	ws.Accounts[address] = account
}

// DeleteAccount 删除账户
func (ws *WorldState) DeleteAccount(address string) {
	ws.mutex.Lock()
	defer ws.mutex.Unlock()

	delete(ws.Accounts, address)
}

// Clone 克隆当前世界状态
func (ws *WorldState) Clone() *WorldState {
	ws.mutex.RLock()
	defer ws.mutex.RUnlock()

	newState := NewWorldState()
	for addr, account := range ws.Accounts {
		newState.Accounts[addr] = account.Clone()
	}
	return newState
}

// ApplyTransaction 应用交易到世界状态
func (ws *WorldState) ApplyTransaction(tx *Transaction) bool {
	// 处理查询交易
	if tx.Type == TxTypeQuery {
		return true // 查询交易总是成功，不会修改世界状态
	}

	// 处理转账交易
	ws.mutex.Lock()
	defer ws.mutex.Unlock()

	// 获取发送方账户
	fromAccount, exists := ws.Accounts[tx.From]
	if !exists || fromAccount == nil {
		return false
	}

	// 检查余额
	if fromAccount.Balance < tx.Value {
		return false
	}

	// 获取接收方账户，如果不存在则创建
	toAccount, exists := ws.Accounts[tx.To]
	if !exists || toAccount == nil {
		toAccount = NewAccount(tx.To, 0)
		ws.Accounts[tx.To] = toAccount
	}

	// 执行转账
	fromAccount.Balance -= tx.Value
	toAccount.Balance += tx.Value
	fromAccount.Nonce++

	return true
}

// ProcessQueryTransaction 处理查询交易并返回账户信息
func (ws *WorldState) ProcessQueryTransaction(tx *Transaction) map[string]*Account {
	ws.mutex.RLock()
	defer ws.mutex.RUnlock()

	// 如果指定了查询账户，则返回该账户
	if tx.From != "" {
		account := ws.Accounts[tx.From]
		if account != nil {
			result := make(map[string]*Account)
			result[tx.From] = account.Clone()
			return result
		}
		return nil
	}

	// 否则返回所有账户
	result := make(map[string]*Account)
	for addr, account := range ws.Accounts {
		result[addr] = account.Clone()
	}
	return result
}

// GetAllAccounts 获取所有账户
func (ws *WorldState) GetAllAccounts() map[string]*Account {
	ws.mutex.RLock()
	defer ws.mutex.RUnlock()

	accounts := make(map[string]*Account)
	for addr, account := range ws.Accounts {
		accounts[addr] = account.Clone()
	}
	return accounts
}

// PrintWorldState 打印世界状态中的所有账户信息
func (ws *WorldState) PrintWorldState() {
	ws.mutex.RLock()
	defer ws.mutex.RUnlock()

	fmt.Println("=========================================")
	fmt.Println("            世界状态账户信息             ")
	fmt.Println("=========================================")

	if len(ws.Accounts) == 0 {
		fmt.Println("当前世界状态中没有账户")
		fmt.Println("=========================================")
		return
	}

	// 将地址排序以保证输出顺序一致
	var addresses []string
	for addr := range ws.Accounts {
		addresses = append(addresses, addr)
	}
	sort.Strings(addresses)

	for i, addr := range addresses {
		account := ws.Accounts[addr]
		fmt.Printf("[%d] 账户地址: %s\n", i+1, addr)
		fmt.Printf("    余额: %d\n", account.Balance)
		fmt.Printf("    Nonce: %d\n", account.Nonce)
		if len(account.Storage) > 0 {
			fmt.Println("    存储数据:")
			for key, value := range account.Storage {
				fmt.Printf("      %s: %s\n", key, value)
			}
		}
		fmt.Println("-----------------------------------------")
	}

	fmt.Println("=========================================")
}
