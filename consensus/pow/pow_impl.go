package pow

import (
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/crypto"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// 创建一个随机数生成器
var rng = rand.New(rand.NewSource(time.Now().UnixNano()))

const Difficulty = 3 // 设置目标难度，越大难度越高

type PowMachine struct {
	State        PowMachineState
	stopMining   chan struct{} // 停止挖矿信号
	miningLock   sync.Mutex    // 保护挖矿状态的锁
	miningActive bool          // 是否正在挖矿
	PowResult    chan MiningResultMsg
}

type PowMachineState struct {
	NodeName        string
	NodeID          common.NodeID
	EpochRandomness uint64
	Nonce           uint64
}

func NewPowMachine(nodeName string, nodeID common.NodeID, epochRandomness uint64, powResult chan MiningResultMsg) *PowMachine {
	// 使用互斥锁保护随机数生成
	var nonceMutex sync.Mutex
	nonceMutex.Lock()
	initialNonce := uint64(rng.Int63())
	nonceMutex.Unlock()

	return &PowMachine{
		State: PowMachineState{
			NodeName:        nodeName,
			NodeID:          nodeID,
			EpochRandomness: epochRandomness,
			Nonce:           initialNonce, // 随机生成初始 nonce
		},
		PowResult:    powResult,
		stopMining:   make(chan struct{}),
		miningLock:   sync.Mutex{},
		miningActive: false,
	}
}

// 生成一个随机的 nonce 值
func generateRandomNonce() uint64 {
	var nonceMutex sync.Mutex
	nonceMutex.Lock()
	defer nonceMutex.Unlock()
	return uint64(rng.Int63())
}

func CalculateHash(nonce uint64, epochRandomness uint64) common.Hash {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint64(buf, nonce)
	binary.BigEndian.PutUint64(buf[8:], uint64(epochRandomness)) // 将epochRandomness转换为uint64并存储
	return crypto.Sha3Hash(buf)
}

// 验证hash值是否符合要求
func IsValidHash(hash common.Hash) bool {
	if len(hash) < Difficulty {
		return false
	}
	for i := 0; i < Difficulty; i++ {
		if hash[i] != 0 { // 修改：检查字节值是否为0，而不是字符'0'
			return false
		}
	}
	return true
}

// 启动挖矿
func (pm *PowMachine) StartMining() {
	pm.miningLock.Lock()

	// 如果已经在挖矿，直接返回
	if pm.miningActive {
		pm.miningLock.Unlock()
		// loglogrus.Log.Infof("PowMachine(%s) already mining, ignoring StartMining call", pm.State.NodeName)
		return
	}

	// 创建新的停止信号 channel
	pm.stopMining = make(chan struct{})
	pm.miningActive = true

	// 随机生成一个新的 nonce 初始值
	pm.State.Nonce = generateRandomNonce()

	// loglogrus.Log.Infof("PowMachine(%s) StartMining with initial nonce: %d", pm.State.NodeName, pm.State.Nonce)
	pm.miningLock.Unlock()

	go func() {
		for {
			select {
			case <-pm.stopMining:
				loglogrus.Log.Infof("PowMachine(%s) mining goroutine stopped", pm.State.NodeName)
				return
			default:
				pm.mineNewBlock()
				time.Sleep(100 * time.Millisecond)
			}
		}
	}()
}

// 停止挖矿
func (pm *PowMachine) StopMining() {
	pm.miningLock.Lock()
	defer pm.miningLock.Unlock()

	// 如果不在挖矿状态，直接返回
	if !pm.miningActive {
		loglogrus.Log.Infof("PowMachine(%s) not mining, ignoring StopMining call", pm.State.NodeName)
		return
	}

	// 关闭停止信号 channel
	close(pm.stopMining)
	pm.miningActive = false
	loglogrus.Log.Infof("PowMachine(%s) mining stopped", pm.State.NodeName)
}

// 挖矿生成MiningResultMsg
func (pm *PowMachine) mineNewBlock() {
	pm.miningLock.Lock()

	// 如果已经在挖矿，直接返回
	if !pm.miningActive {
		pm.miningLock.Unlock()
		return
	}

	// 使用本地副本避免竞争
	miningStop := pm.stopMining

	pm.miningLock.Unlock()

	// 工作量证明
	for {
		select {
		case <-miningStop:
			loglogrus.Log.Infof("Mining interrupted during block mining")
			return
		default:
			// 检查是否满足难度要求
			hash := CalculateHash(pm.State.Nonce, pm.State.EpochRandomness)
			if IsValidHash(hash) {
				loglogrus.Log.Infof("Mined new Nonce %d (十六进制: %016x) and EpochRandomness %d with hash: %x", pm.State.Nonce, pm.State.Nonce, pm.State.EpochRandomness, hash)

				// 保存当前成功的 Nonce 值，避免后续修改
				successNonce := pm.State.Nonce

				// 发送挖矿结果
				pm.PowResult <- MiningResultMsg{
					NodeName: pm.State.NodeName,
					NodeID:   pm.State.NodeID,
					Nonce:    fmt.Sprintf("%d", successNonce), // 使用保存的 Nonce 值
				}

				// 挖矿成功后不自动设置 miningActive = false
				// 让 StopMining 来负责停止挖矿
				return
			}

			// 增加Nonce继续尝试
			pm.State.Nonce++
		}
	}
}
