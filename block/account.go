package block

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"log"
)

var globalAccountAddresses = make(map[string]Account)

type Account struct {
	Address string            // 账户地址（唯一标识）
	Balance uint64            // 账户余额
	Nonce   uint64            // 交易计数器，防止重放攻击
	Storage map[string]string // 存储数据（可选，用于智能合约等扩展功能）
}

// NewAccount 创建一个新账户
func NewAccount(address string, balance uint64) *Account {
	return &Account{
		Address: address,
		Balance: balance,
		Nonce:   0,
		Storage: make(map[string]string),
	}
}

// Clone 克隆账户
func (a *Account) Clone() *Account {
	storage := make(map[string]string)
	for k, v := range a.Storage {
		storage[k] = v
	}

	return &Account{
		Address: a.Address,
		Balance: a.Balance,
		Nonce:   a.Nonce,
		Storage: storage,
	}
}

func GenerateAddress() string {
	address := make([]byte, 20)
	_, err := rand.Read(address)
	if err != nil {
		log.Fatal("Error generating address:", err)
	}
	return fmt.Sprintf("%x", address)
}

func GenerateDeterministicAddress(name string) string {
	if account, exists := globalAccountAddresses[name]; exists {
		return account.Address
	}
	// 使用SHA-256哈希
	hash := sha256.Sum256([]byte(name))
	address := fmt.Sprintf("%x", hash[:20])
	return address
}
