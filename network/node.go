package network

import (
	"bytes"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"ELASTICO/Elastico/block"
	"ELASTICO/Elastico/common"
	common2 "ELASTICO/Elastico/consensus/com"
	"ELASTICO/Elastico/consensus/final"
	"ELASTICO/Elastico/consensus/pbft"
	consensus "ELASTICO/Elastico/consensus/pbft"
	"ELASTICO/Elastico/consensus/pow"
	"ELASTICO/Elastico/crypto"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"ELASTICO/Elastico/pool"
	"ELASTICO/Elastico/utils"
)

const (
	MinAccumulatedTx = 2 // 启动一轮共识最少需要的交易数
)

var (
	MaxWaitingTx = 30 * time.Second // 启动一轮共识最多等待的时间
	s            = 2                //分片数量
	c            = 4                //每个分片的数量
)

type Node struct {
	prvKey *ecdsa.PrivateKey
	pubKey *ecdsa.PublicKey
	NodeID common.NodeID // 本地节点的NodeID(用于区块和交易的节点标识符)

	NodeName      string            // 本地节点的名称(用于共识节点间通信的节点标识符)
	NodeNameTable map[string]string // key=nodeID, value=url  记录其他节点的信息

	NodeInfoTable      map[common.NodeID]common2.NodeInfo
	NodeInfoTableMutex sync.RWMutex

	View         *View            // 当前视图状态
	CurrentState *consensus.State // 当前视图共识状态

	CommittedMsgs []*consensus.RequestMsg // 存放所有已经完成pbft共识的request消息(完成commit,执行reply之前)
	MsgBuffer     *MsgBuffer              // 缓存池
	MsgEntrance   chan interface{}        // 与业务二进行通信的管道
	MsgDelivery   chan interface{}
	Alarm         chan bool
	PowResult     chan pow.MiningResultMsg

	// 区块链相关信息
	BlockchainInfo *block.Blockchain // 区块链信息
	TempBlock      *block.Block      // 当前正在共识的区块(用于临时存储pbft的block)
	// CurrentVersion common.Hash // 头区块哈希值
	// CurrentHeight  uint64      // 当前区块高度
	// TxCount        uint64      // 已上链的交易总数

	WaitingTransactions      []block.Transaction // 等待进行共识的交易(交易由客户端的request生成)
	WaitingTransactionsMutex sync.RWMutex

	LastConsensusFinTime time.Time // 上次共识结束的时间

	PoP int // 0: pow, 1: pbft,2:全局共识

	//pow
	PowMachine *pow.PowMachine

	//建立过程委员会临时变量，分片后要清空
	InitCommissionNodes            map[common.NodeID]common2.NodeInfo //目录委员会信息
	CommissionNodeIDtoCommissionID map[common.NodeID]uint64           // 记录节点ID到委员会ID的映射
	Commission                     map[uint64][]common2.NodeInfo      // 委员会信息
	ReceivedReplies                map[uint64]int                     // 统计收到的reply

	// 添加互斥锁保护上面的变量
	InitCommissionNodesMutex sync.RWMutex
	CommissionMutex          sync.RWMutex

	//最终共识临时变量
	FinalConsensusProcessor *final.FinalConsensus
	FinalCommissionReplies  map[common.NodeID]pbft.FinPBFTMsg
	FinalCommissionMutex    sync.RWMutex
	FinalBlock              *block.Block

	ReceivedMenus map[string]int                   // key为目录hash或序列化字符串，value为收到次数
	MenuCache     map[string]pow.CommissionMenuMsg // 保存原始目录内容
}

// 消息缓存池
type MsgBuffer struct {
	ReqMsgs            *pool.RequestMsgPool
	PrePrepareMsgs     *pool.PrePrepareMsgPool
	PrepareMsgs        *pool.PrepareMsgPool
	CommitMsgs         *pool.CommitMsgPool
	FinPBFTMsgs        *pool.FinPBFTMsgPool
	MiningResultMsgs   *pool.MiningResultPool
	CommissionMenuMsgs *pool.CommissionMenuPool
	PBFTBlockMsgs      *pool.PBFTBlockPool
}

// 当前视图
type View struct {
	// ID                      uint64                     //视图ID
	CommissionID            uint64                        //委员会ID
	CommissionNodes         map[uint64][]common2.NodeInfo //委员会节点信息
	InitCommissionID        uint64                        //目录委员会ID
	InitCommissionMainNode  common.NodeID                 //目录委员会主节点ID
	FinalCommissionID       uint64                        //最终委员会ID
	FinalCommissionMainNode common.NodeID                 //最终委员会主节点ID
	PrimaryName             string                        //主节点nodeName
	PrimaryID               common.NodeID                 //主节点nodeID
}

const ResolvingTimeDuration = time.Millisecond * 1000 // 1 second.
const f = 1                                           // pbft共识所需的参数f

// 根据NodeID创建一个新节点:
// 1.创建必要的节点资源NodeID/NodeTable/View/CurrentState/CommittedMsgs/MsgBuffer)
// 2.开启必要的处理协程 :
//
//	2.1 go node.dispatchMsg() 接收协程
//	2.2 go node.alarmToDispatcher() 定时器触发共识开启协程,另一种方式触发node.dispatchMsg()
//	2.3 go node.resolveMsg() 消息处理协程
func NewNode(nodeName string, pbft_cluser map[string]string) *Node {
	// const viewID = 10000000000 // 临时用视图ID

	node := &Node{
		// Hard-coded for test.
		NodeName:      nodeName,
		NodeNameTable: pbft_cluser,

		//区块链初始化
		BlockchainInfo: block.NewBlockchain(map[string]uint64{}),

		NodeInfoTable: make(map[common.NodeID]common2.NodeInfo),

		PoP: 0,

		View: &View{},

		// Consensus-related struct
		CurrentState:  nil,
		CommittedMsgs: make([]*consensus.RequestMsg, 0),
		MsgBuffer: &MsgBuffer{
			ReqMsgs:            pool.NewReqMsgPool(),
			PrePrepareMsgs:     pool.NewPPMsgPool(),
			PrepareMsgs:        pool.NewPreMsgPool(),
			CommitMsgs:         pool.NewCommitMsgPool(),
			FinPBFTMsgs:        pool.NewFinPBFTMsgPool(),
			MiningResultMsgs:   pool.NewMiningResultPool(),
			CommissionMenuMsgs: pool.NewCommissionMenuPool(),
			PBFTBlockMsgs:      pool.NewPBFTBlockPool(),
		},

		// Channels
		MsgEntrance: make(chan interface{}),
		MsgDelivery: make(chan interface{}),
		Alarm:       make(chan bool),
		PowResult:   make(chan pow.MiningResultMsg),

		Commission:                     make(map[uint64][]common2.NodeInfo),
		InitCommissionNodes:            make(map[common.NodeID]common2.NodeInfo),
		CommissionNodeIDtoCommissionID: make(map[common.NodeID]uint64),
		ReceivedReplies:                make(map[uint64]int),
		ReceivedMenus:                  make(map[string]int),
		MenuCache:                      make(map[string]pow.CommissionMenuMsg),
		LastConsensusFinTime:           time.Now(),
	}

	if prv, err := crypto.GenerateKey(); err != nil { // 1.生成私钥
		loglogrus.Log.Errorf("[Network] 当前节点无法无法生成私钥,err:%v\n", err)
		os.Exit(1)
	} else {
		node.prvKey = prv
		node.pubKey = prv.Public().(*ecdsa.PublicKey) // 2.生成公钥
		node.NodeID = crypto.KeytoNodeID(node.pubKey) // 3.生成NodeID

		node.NodeInfoTable[node.NodeID] = common2.NodeInfo{NodeID: node.NodeID, NodeName: node.NodeName, NodeUrl: node.NodeNameTable[node.NodeName]}
	}

	// 设置交易执行结果回调
	node.BlockchainInfo.OnTransactionExecuted = node.SendTransactionResult

	//初始化pow机
	node.PowMachine = pow.NewPowMachine(node.NodeName, node.NodeID, node.BlockchainInfo.BlocksByHash[node.BlockchainInfo.PrevHash].EpochRandomness, node.PowResult)

	loglogrus.Log.Infof("[Network] 节点生成成功,NodeName(%s),NodeID(%x),url:%s\n", node.NodeName, node.NodeID, node.NodeNameTable[node.NodeName])

	// loglogrus.Log.Infof("[Network] 节点%s初始epochRandomness:%d", node.NodeName, node.PowMachine.State.EpochRandomness)
	//这是一直开启的
	go node.mining()
	// Start message dispatcher
	go node.dispatchMsg() //负责从node.MsgEntrance管道读取业务二产生消息存放到对应消息池中

	// Start alarm trigger
	go node.alarmToDispatcher() //定时扫描消息池中的消息,传递给协程3进行共识处理

	// Start message resolver
	go node.resolveMsg()

	// 负责利用来自客户端的请求启动一次共识
	go node.transactionConsensus()

	return node
}

// 发送交易结果给客户端
func (node *Node) SendTransactionResult(tx *block.Transaction, success bool, data interface{}) {
	if tx.CallbackUrl == "" {
		return
	}

	// 创建简化的执行结果（模仿POW项目），保持与客户端兼容
	result := common2.ExcuteResult{
		NodeName:  node.NodeName,
		TimeStamp: uint64(tx.Timestamp),
		Result:    tx.TxID.Hex(), // 只返回交易ID
		Error:     "nil",
	}

	// 如果是查询交易，添加查询结果
	if tx.Type == block.TxTypeQuery && data != nil {
		result.Data = data
	}

	// 如果交易失败，设置错误信息
	if !success {
		result.Error = "Transaction failed"
	}

	jsonData, err := json.Marshal(result)
	if err != nil {
		loglogrus.Log.Errorf("[Network] 交易结果编码失败: %v", err)
		return
	}

	// 发送结果到客户端
	url := "http://" + tx.CallbackUrl + "/result"
	resp, err := http.Post(url, "application/json", bytes.NewBuffer(jsonData))
	if err != nil {
		loglogrus.Log.Errorf("[Network] 发送交易结果失败 %s: %v", tx.CallbackUrl, err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		loglogrus.Log.Errorf("[Network] 客户端返回非200状态码: %d", resp.StatusCode)
	} else {
		loglogrus.Log.Infof("[Network] 交易结果已发送至客户端 %s, 交易ID: %s, 执行状态: %t",
			tx.CallbackUrl, tx.TxID.Hex(), success)
	}
}

// //////////////////////////////////////////////////////////////////////////////////////////pow阶段
// 挖矿，如果有结果则根据现有的委员会信息，如果目录委员会没满，则广播结果并进入目录委员会（第一位加入的为领导者），如果目录委员会满了则只广播给目录委员会成员
func (node *Node) mining() {
	for {
		// 只在PoW阶段进行挖矿
		if node.PoP == 0 {
			// 等待挖矿结果
			loglogrus.Log.Infof("[Network] 节点%s等待挖矿结果...", node.NodeName)
			if powResult, ok := <-node.PowResult; ok {

				// 检查是否已经加入了某个委员会，避免重复发送
				if node.View.CommissionID != 0 {
					loglogrus.Log.Infof("[Network] 节点%s已经加入委员会%d，跳过挖矿结果处理", node.NodeName, node.View.CommissionID)
					// 停止挖矿，避免继续产生结果
					node.PowMachine.StopMining()
					continue
				}

				//先暂停挖矿
				loglogrus.Log.Infof("[Network] 节点%s挖矿成功，停止挖矿", node.NodeName)
				node.PowMachine.StopMining()

				miningResultMsg := pow.MiningResultMsg{
					NodeName: powResult.NodeName,
					NodeID:   powResult.NodeID,
					Nonce:    powResult.Nonce, // 直接使用接收到的 Nonce 字符串
				}

				// 添加数字签名
				miningResultMsg.DigitalSignature(node.prvKey)
				loglogrus.Log.Infof("[Network] 节点%s挖矿成功,准备发送Nonce:%s，并添加签名", node.NodeName, powResult.Nonce)

				// 获取锁
				node.InitCommissionNodesMutex.Lock()
				node.CommissionMutex.Lock()

				if len(node.InitCommissionNodes) < c {
					node.InitCommissionNodes[node.NodeID] = common2.NodeInfo{NodeID: node.NodeID, NodeName: node.NodeName, NodeUrl: node.NodeNameTable[node.NodeName]}
					node.Broadcast(miningResultMsg, "/pow")
					//将自己加入目录委员会
					loglogrus.Log.Infof("[Network] 节点%s加入目录委员会", node.NodeName)
					node.Commission[1] = append(node.Commission[1], common2.NodeInfo{
						NodeID:   node.NodeID,
						NodeName: node.NodeName,
						NodeUrl:  node.NodeNameTable[node.NodeName],
					})
					node.View.CommissionID = 1

					// 释放锁
					node.CommissionMutex.Unlock()
					node.InitCommissionNodesMutex.Unlock()
				} else {
					// 释放锁
					node.CommissionMutex.Unlock()
					node.InitCommissionNodesMutex.Unlock()

					node.SubmittoCommission(miningResultMsg, "/pow")
				}
			} else {
				// 当不在PoW阶段时，等待状态变化
				loglogrus.Log.Debugf("[Network] 节点%s当前不在PoW阶段(PoP=%d)，等待状态变化", node.NodeName, node.PoP)
				time.Sleep(1 * time.Second)
			}
		}
	}
}

// 目录委员会接受节点pow，分配委员会
func (node *Node) acceptPow(powResult pow.MiningResultMsg) {

	// 验证数字签名
	msgHash := powResult.Hash()
	if !common2.ValidateSignature(msgHash, powResult.NodeID, powResult.Signature) {
		loglogrus.Log.Warnf("[Network] 节点%s接收到的PoW结果签名验证失败，拒绝处理", node.NodeName)
		return
	}
	// loglogrus.Log.Infof("[Network] 节点%s接收到的PoW结果签名验证成功", node.NodeName)

	// 将接收到的 Nonce 字符串转换为 uint64
	nonce, err := strconv.ParseUint(powResult.Nonce, 10, 64)
	if err != nil {
		loglogrus.Log.Errorf("[Network] 节点%s接收到的PoW结果Nonce转换失败: %v", node.NodeName, err)
		return
	}
	EpochRandomness := node.BlockchainInfo.BlocksByHash[node.BlockchainInfo.PrevHash].EpochRandomness

	powHash := pow.CalculateHash(nonce, EpochRandomness)
	powHashValid := pow.IsValidHash(powHash)

	// 添加详细日志，显示哈希值的十六进制表示
	loglogrus.Log.Infof("[Network] 验证节点%s的PoW结果，Nonce: %d,EpochRandomness: %d, Hash: %x, 有效性: %t",
		powResult.NodeName, nonce, EpochRandomness, powHash, powHashValid)

	if !powHashValid {
		loglogrus.Log.Infof("[Network] 节点%s的PoW结果因为hash值不合法被拒绝", powResult.NodeName)
		reply := pow.MiningResultMsgReply{
			CommissionID: 0,
			Passed:       false,
		}
		jsonMsg, _ := json.Marshal(reply) //对需要进行广播的消息进行json编码
		send(node.NodeNameTable[powResult.NodeName]+"/powReply", jsonMsg)
		return
	}

	// 获取锁
	node.InitCommissionNodesMutex.Lock()
	node.CommissionMutex.Lock()

	//如果目录委员会没满则加入目录委员会
	if len(node.InitCommissionNodes) < c {
		node.InitCommissionNodes[powResult.NodeID] = common2.NodeInfo{
			NodeID:   powResult.NodeID,
			NodeName: powResult.NodeName,
			NodeUrl:  node.NodeNameTable[powResult.NodeName],
		}
		node.Commission[1] = append(node.Commission[1], common2.NodeInfo{
			NodeID:   powResult.NodeID,
			NodeName: powResult.NodeName,
			NodeUrl:  node.NodeNameTable[powResult.NodeName],
		})

		// 释放锁
		node.CommissionMutex.Unlock()
		node.InitCommissionNodesMutex.Unlock()
		return
	}

	//如果自己不是委员会成员，则不管
	if node.View.CommissionID != 1 {
		// 释放锁
		node.CommissionMutex.Unlock()
		node.InitCommissionNodesMutex.Unlock()
		return
	}

	//如果目录委员会满了则计算委员会ID
	committeeID := int(powHash[len(powHash)-1])%(s-1) + 2

	// 检查该委员会是否已满
	if len(node.Commission[uint64(committeeID)]) < c {
		//如果该节点已经加入过委员会，则不重复加入
		if node.CommissionNodeIDtoCommissionID[powResult.NodeID] != 0 {
			loglogrus.Log.Infof("[Network] 节点%s已经加入过委员会，不重复加入", powResult.NodeName)
			node.CommissionMutex.Unlock()
			node.InitCommissionNodesMutex.Unlock()
			return
		}
		// 加入对应委员会
		node.Commission[uint64(committeeID)] = append(node.Commission[uint64(committeeID)], common2.NodeInfo{
			NodeID:   powResult.NodeID,
			NodeName: powResult.NodeName,
			NodeUrl:  node.NodeNameTable[powResult.NodeName],
		})
		// 记录映射
		node.CommissionNodeIDtoCommissionID[powResult.NodeID] = uint64(committeeID)

		// 在发送回复前释放锁，防止死锁
		node.CommissionMutex.Unlock()
		node.InitCommissionNodesMutex.Unlock()

		// reply给该节点
		reply := pow.MiningResultMsgReply{
			CommissionID: uint64(committeeID),
			Passed:       true,
			NodeID:       node.NodeID, // 添加发送节点ID
		}
		// 添加数字签名
		reply.DigitalSignature(node.prvKey)
		jsonMsg, _ := json.Marshal(reply) //对需要进行广播的消息进行json编码
		send(node.NodeNameTable[powResult.NodeName]+"/powReply", jsonMsg)
	} else {
		// 释放锁
		node.CommissionMutex.Unlock()
		node.InitCommissionNodesMutex.Unlock()

		loglogrus.Log.Infof("[Network] 节点%s的PoW结果因为委员会满了被拒绝", powResult.NodeName)
		// 该委员会已满，可以选择丢弃或返回失败
		reply := pow.MiningResultMsgReply{
			CommissionID: uint64(committeeID),
			Passed:       false,
			NodeID:       node.NodeID, // 添加发送节点ID
		}
		// 添加数字签名
		reply.DigitalSignature(node.prvKey)
		jsonMsg, _ := json.Marshal(reply) //对需要进行广播的消息进行json编码
		send(node.NodeNameTable[powResult.NodeName]+"/powReply", jsonMsg)
	}

	// 获取锁，检查是否所有委员会都满
	node.CommissionMutex.RLock()
	isFull := node.allCommitteesFull()
	node.CommissionMutex.RUnlock()

	if isFull {
		node.publishCommission()
	}
}

// 判断所有委员会是否满
func (node *Node) allCommitteesFull() bool {
	// 注意：调用此函数时应该已经获取了 CommissionMutex 的读锁
	for i := 1; i < s+1; i++ {
		if len(node.Commission[uint64(i)]) < c {
			return false
		}
	}

	// 当所有委员会都满了，输出所有节点的NodeName和它们所在的委员会ID
	loglogrus.Log.Infof("[Network] 所有委员会已满，输出所有节点信息:")

	// 输出目录委员会节点
	loglogrus.Log.Infof("[Network] 目录委员会(ID=1)节点:")
	for _, nodeInfo := range node.Commission[1] {
		loglogrus.Log.Infof("    节点名称: %s, 节点ID: %x", nodeInfo.NodeName, nodeInfo.NodeID)
	}

	// 输出其他委员会节点
	for i := 2; i < s+1; i++ {
		loglogrus.Log.Infof("[Network] 委员会%d节点:", i)
		for _, nodeInfo := range node.Commission[uint64(i)] {
			loglogrus.Log.Infof("    节点名称: %s, 节点ID: %x", nodeInfo.NodeName, nodeInfo.NodeID)
		}
	}

	// 统计已分配的节点总数
	totalAssignedNodes := 0
	for i := 1; i < s+1; i++ {
		totalAssignedNodes += len(node.Commission[uint64(i)])
	}
	loglogrus.Log.Infof("[Network] 已分配节点总数: %d, 节点表总数: %d", totalAssignedNodes, len(node.NodeNameTable))

	return true
}

// 节点接收MiningResultMsgReply后，初始化本地的commissionID
func (node *Node) initCommissionID(reply pow.MiningResultMsgReply) {

	// 验证数字签名
	msgHash := reply.Hash()
	if !common2.ValidateSignature(msgHash, reply.NodeID, reply.Signature) {
		loglogrus.Log.Warnf("[Network] 节点%s接收到的PoW回复签名验证失败，拒绝处理", node.NodeName)
		return
	}
	// loglogrus.Log.Infof("[Network] 节点%s接收到的PoW回复签名验证成功", node.NodeName)

	if node.View.CommissionID != 0 {
		// 检查是否自封为目录委员会节点（CommissionID=1）但收到了足够多其他真实委员会节点的回复
		if node.View.CommissionID == 1 && reply.CommissionID != 1 && reply.Passed {
			if node.ReceivedReplies == nil {
				node.ReceivedReplies = make(map[uint64]int)
			}
			node.ReceivedReplies[reply.CommissionID]++

			// 如果收到了超过半数节点对同一委员会ID的确认，则需要修改自己的委员会ID
			if node.ReceivedReplies[reply.CommissionID] > c/2 {
				loglogrus.Log.Infof("[Network] 节点%s原先自封为目录委员会节点(ID=1)，但收到足够多真正委员会节点确认应属于委员会%d，正在更新委员会ID",
					node.NodeName, reply.CommissionID)

				// 修改委员会ID
				node.View.CommissionID = reply.CommissionID
				loglogrus.Log.Infof("[Network] 节点%s成功更新委员会ID为%d", node.NodeName, reply.CommissionID)
			}
		}
		return
	}
	if reply.Passed == false {
		loglogrus.Log.Infof("[Network] 节点%s的PoW结果被拒绝", node.NodeName)

		// 确保 CommissionID 重置为0
		node.View.CommissionID = 0

		// 只有在PoP=0阶段才重新启动挖矿
		if node.PoP == 0 {
			// 确保先停止当前的挖矿
			node.PowMachine.StopMining()

			// 等待一段时间，确保之前的挖矿goroutine已经完全停止
			time.Sleep(200 * time.Millisecond)

			// 重新创建一个新的 PowMachine
			node.PowMachine = pow.NewPowMachine(
				node.NodeName,
				node.NodeID,
				node.BlockchainInfo.BlocksByHash[node.BlockchainInfo.PrevHash].EpochRandomness,
				node.PowResult,
			)

			loglogrus.Log.Infof("[Network] 节点%s重新开始挖矿", node.NodeName)
			go node.PowMachine.StartMining()
		} else {
			loglogrus.Log.Infof("[Network] 节点%s当前不在PoW阶段(PoP=%d)，不重新挖矿", node.NodeName, node.PoP)
		}
		return
	}

	loglogrus.Log.Infof("[Network] 节点%s的PoW结果被接受，委员会ID=%d", node.NodeName, reply.CommissionID)

	if node.ReceivedReplies == nil {
		node.ReceivedReplies = make(map[uint64]int)
	}
	node.ReceivedReplies[reply.CommissionID]++
	if node.ReceivedReplies[reply.CommissionID] > c/2 {
		node.View.CommissionID = reply.CommissionID
		loglogrus.Log.Infof("[Network] 节点%s成功加入委员会%d", node.NodeName, reply.CommissionID)
	}
}

// 目录委员会成员发现委员会都满了，则整理最终目录并公示，发送委员会目录
func (node *Node) publishCommission() {
	// 获取锁
	node.CommissionMutex.RLock()

	// 确保按照统一的规则处理委员会信息
	sortedCommission := make(map[uint64][]common2.NodeInfo)

	// 复制Commission数据
	for commID, nodes := range node.Commission {
		if len(nodes) > 0 {
			// 对每个委员会的节点按照NodeID排序
			sortedNodes := make([]common2.NodeInfo, len(nodes))
			copy(sortedNodes, nodes)
			sort.SliceStable(sortedNodes, func(i, j int) bool {
				// 直接比较NodeID的字节序列
				return bytes.Compare(sortedNodes[i].NodeID[:], sortedNodes[j].NodeID[:]) < 0
			})
			sortedCommission[commID] = sortedNodes
		}
	}

	// 释放锁
	node.CommissionMutex.RUnlock()

	// 使用排序后的委员会信息创建消息
	menu := pow.CommissionMenuMsg{
		NodeID:                  node.NodeID,
		CommissionNodes:         sortedCommission,              // 使用排序后的委员会
		InitCommissionID:        1,                             // 目录委员会ID
		InitCommissionMainNode:  sortedCommission[1][0].NodeID, // 使用排序后的第一个节点作为主节点
		FinalCommissionID:       1,                             // 可根据实际设置
		FinalCommissionMainNode: sortedCommission[1][0].NodeID, // 使用排序后的第一个节点作为主节点
	}

	// 添加数字签名
	menu.DigitalSignature(node.prvKey)

	// 添加详细日志
	commSizes := make(map[uint64]int)
	for commID, nodes := range sortedCommission {
		commSizes[commID] = len(nodes)
	}
	loglogrus.Log.Infof("[Network]目录委员会节点%s生成委员会目录，包含%d个委员会，目录委员会大小=%d",
		node.NodeName, len(sortedCommission), len(sortedCommission[1]))
	loglogrus.Log.Infof("[Network]目录委员会节点%s开始发布委员会目录", node.NodeName)
	go node.Broadcast(menu, "/commissionMenu")
	node.onReceiveCommissionMenu(menu) // 处理自己的消息
}

// 各节点根据目录委员会成员发送的CommissionMenuMsg选择最多数的目录，然后调用initCommissionInfo进行初始化,并停止挖矿·
func (node *Node) initCommission(commissionMenuMsg pow.CommissionMenuMsg) {
	node.PowMachine.StopMining()
	node.initCommissionInfo(commissionMenuMsg)
	//重新初始化计算时间
	node.LastConsensusFinTime = time.Now()
	loglogrus.Log.Infof("[Network] 节点%s初始化委员会信息完成，进入pbft共识阶段", node.NodeName)
	if node.CurrentState != nil {
		node.CurrentState.CommissionID = node.View.CommissionID
	}
	node.PoP = 1 //进入pbft共识

}

// 初始化委员会信息
func (node *Node) initCommissionInfo(commissionMenuMsg pow.CommissionMenuMsg) {
	// 实现根据目录委员会的委员会目录公布结果初始化view
	node.View.CommissionNodes = commissionMenuMsg.CommissionNodes
	node.View.InitCommissionID = commissionMenuMsg.InitCommissionID
	node.View.InitCommissionMainNode = commissionMenuMsg.InitCommissionMainNode
	node.View.FinalCommissionID = commissionMenuMsg.FinalCommissionID
	node.View.FinalCommissionMainNode = commissionMenuMsg.FinalCommissionMainNode

	// 添加检查，避免索引越界
	if nodes, ok := commissionMenuMsg.CommissionNodes[node.View.CommissionID]; ok && len(nodes) > 0 {
		node.View.PrimaryName = nodes[0].NodeName
		node.View.PrimaryID = nodes[0].NodeID
	} else {
		loglogrus.Log.Errorf("[Network] 委员会ID %d 不存在或其节点列表为空", node.View.CommissionID)
		// 可能需要设置默认值或者进行其他错误处理
	}

	//清空临时变量
	node.InitCommissionNodesMutex.Lock()
	node.CommissionMutex.Lock()

	node.InitCommissionNodes = make(map[common.NodeID]common2.NodeInfo)
	node.CommissionNodeIDtoCommissionID = make(map[common.NodeID]uint64)
	node.Commission = make(map[uint64][]common2.NodeInfo)
	node.ReceivedReplies = make(map[uint64]int)
	node.ReceivedMenus = nil
	node.MenuCache = nil

	node.CommissionMutex.Unlock()
	node.InitCommissionNodesMutex.Unlock()
}

func (node *Node) onReceiveCommissionMenu(menu pow.CommissionMenuMsg) {
	// 验证数字签名
	msgHash := menu.Hash()
	if !common2.ValidateSignature(msgHash, menu.NodeID, menu.Signature) {
		loglogrus.Log.Warnf("[Network] 节点%s接收到的委员会目录消息签名验证失败，拒绝处理", node.NodeName)
		return
	}
	// loglogrus.Log.Infof("[Network] 节点%s接收到的委员会目录消息签名验证成功", node.NodeName)

	// 加锁保护对 ReceivedMenus 和 MenuCache 的访问
	node.InitCommissionNodesMutex.Lock()
	defer node.InitCommissionNodesMutex.Unlock()

	if node.ReceivedMenus == nil {
		node.ReceivedMenus = make(map[string]int)
		node.MenuCache = make(map[string]pow.CommissionMenuMsg)
	}

	// 提取关键信息作为key，而不是使用整个JSON
	// 使用委员会结构和ID作为比较依据
	var keyParts []string

	// 添加初始委员会和最终委员会ID
	keyParts = append(keyParts, fmt.Sprintf("init:%d", menu.InitCommissionID))
	keyParts = append(keyParts, fmt.Sprintf("final:%d", menu.FinalCommissionID))

	// 对委员会进行排序，确保顺序一致
	commIDs := make([]uint64, 0)
	for commID := range menu.CommissionNodes {
		commIDs = append(commIDs, commID)
	}
	sort.Slice(commIDs, func(i, j int) bool {
		return commIDs[i] < commIDs[j]
	})

	// 为每个委员会添加大小信息
	for _, commID := range commIDs {
		keyParts = append(keyParts, fmt.Sprintf("comm:%d:size:%d",
			commID, len(menu.CommissionNodes[commID])))
	}

	// 生成key
	key := strings.Join(keyParts, "|")

	// 计数和缓存
	node.ReceivedMenus[key]++
	node.MenuCache[key] = menu

	// loglogrus.Log.Infof("[Network] 节点%s已收到%d个相同的委员会目录消息，需要%d个才能初始化",
	// 	node.NodeName, node.ReceivedMenus[key], c/2+1)

	if node.ReceivedMenus[key] >= c/2+1 { // 要求严格多数
		// 超过c/2个相同目录，初始化
		loglogrus.Log.Infof("[Network] 节点%s收到足够的委员会目录消息，开始初始化", node.NodeName)

		// 在调用 initCommission 前释放锁，因为 initCommission 中也会获取锁
		// 为了避免死锁，先制作一个 menu 的拷贝
		menuCopy := menu
		node.InitCommissionNodesMutex.Unlock()

		node.initCommission(menuCopy)

		// initCommission 执行完后再次获取锁，设置变量为 nil
		node.InitCommissionNodesMutex.Lock()
		// 可选：防止重复初始化
		node.ReceivedMenus = nil
		node.MenuCache = nil
	}
}

/////////////////////////////////////////////////////////////////////////////////////////////////信息发送

// 向其他共识节点发送共识消息
// func send(url string, msg []byte) {
// 	buff := bytes.NewBuffer(msg)
// 	http.Post("http://"+url, "application/json", buff)
// }

func send(url string, msg []byte) error {
	buff := bytes.NewBuffer(msg)
	resp, err := http.Post("http://"+url, "application/json", buff)
	if err != nil {
		loglogrus.Log.Errorf("[Network] 发送消息到%s失败: %v", url, err)
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		loglogrus.Log.Errorf("[Network] 发送消息到%s返回非200状态: %d", url, resp.StatusCode)
		return fmt.Errorf("非200状态: %d", resp.StatusCode)
	}
	return nil
}

// 将传入的共识消息进行json编码,然后广播(http Post)给其他所有的共识节点
func (node *Node) Broadcast(msg interface{}, path string) map[string]error {
	errorMap := make(map[string]error)

	for nodeName, url := range node.NodeNameTable { //遍历node.NodeTable,获取其他共识节点的nodeID和url
		// loglogrus.Log.Infof("[Network] 节点%s开始广播消息到%s", node.NodeName, nodeName)
		if nodeName == node.NodeName { //跳过本地节点
			continue
		}

		jsonMsg, err := json.Marshal(msg) //对需要进行广播的消息进行json编码
		if err != nil {
			errorMap[nodeName] = err
			continue
		}

		send(url+path, jsonMsg) //发送到其他共识节点的相应目录下(不同目录存放不同阶段的共识消息)
	}

	if len(errorMap) == 0 {
		return nil
	} else {
		return errorMap
	}
}

// 将传入的共识消息进行json编码,然后广播(http Post)给委员会其他所有的共识节点
func (node *Node) BroadcasttoCommission(msg interface{}, path string) map[string]error {
	errorMap := make(map[string]error)

	for _, nodeInfo := range node.View.CommissionNodes[node.View.CommissionID] { //遍历node.NodeTable,获取其他共识节点的nodeID和url
		if nodeInfo.NodeID == node.NodeID { //跳过本地节点
			continue
		}

		jsonMsg, err := json.Marshal(msg) //对需要进行广播的消息进行json编码
		if err != nil {
			errorMap[nodeInfo.NodeName] = err
			continue
		}

		send(nodeInfo.NodeUrl+path, jsonMsg) //发送到其他共识节点的相应目录下(不同目录存放不同阶段的共识消息)
	}

	if len(errorMap) == 0 {
		return nil
	} else {
		return errorMap
	}
}

// 委员会成员提交pow结果
func (node *Node) SubmittoCommission(msg interface{}, path string) map[string]error {
	errorMap := make(map[string]error)

	// 获取读锁
	node.InitCommissionNodesMutex.RLock()

	for _, nodeInfo := range node.InitCommissionNodes { //遍历node.NodeTable,获取其他共识节点的nodeID和url
		if nodeInfo.NodeID == node.NodeID { //跳过本地节点
			continue
		}

		jsonMsg, err := json.Marshal(msg) //对需要进行广播的消息进行json编码
		if err != nil {
			errorMap[nodeInfo.NodeName] = err
			continue
		}

		send(nodeInfo.NodeUrl+path, jsonMsg) //发送到其他共识节点的相应目录下(不同目录存放不同阶段的共识消息)
	}

	// 释放读锁
	node.InitCommissionNodesMutex.RUnlock()

	if len(errorMap) == 0 {
		return nil
	} else {
		return errorMap
	}
}

// 向最终委员会广播消息
func (node *Node) BroadcasttoFinalCommission(msg interface{}, path string) error {
	// 获取最终委员会的所有节点
	finalCommissionNodes := node.View.CommissionNodes[node.View.FinalCommissionID]

	for _, nodeInfo := range finalCommissionNodes {
		if nodeInfo.NodeID == node.NodeID { // 跳过本地节点
			continue
		}

		jsonMsg, err := json.Marshal(msg)
		if err != nil {
			loglogrus.Log.Errorf("消息序列化失败: %v", err)
			continue
		}

		send(nodeInfo.NodeUrl+path, jsonMsg)
	}

	return nil
}

// ///////////////////////////////////////////////////////////////////////////////////////////////pbft阶段
// 向当前view所属的commission的主节点发送 FinPBFTMsg消息
func (node *Node) Reply(msg *pbft.FinPBFTMsg) error {
	// Print all committed messages.
	// for _, value := range node.CommittedMsgs {
	// 	loglogrus.Log.Infof("通过PBFT完成共识, RequestMsg --- clientID:%s 的 Requst Msg:  %d, %s, %d\n", value.ClientID, value.Timestamp, value.Operation, value.SequenceID)
	// }
	loglogrus.Log.Infof("当前节点(%s) 完成PBFT共识, 区块ID: %x\n", node.NodeName, msg.BlockID)

	jsonMsg, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	// zapConfig.SugarLogger.Debugf("目标url:%s", node.NodeTable[node.View.Primary])
	send(node.NodeNameTable[node.View.PrimaryName]+"/reply", jsonMsg) //向当前view的主节点发送FinPBFTMsg回复,需要主节点将最终块FINblock发送给最终委员会节点

	return nil
}

// 生成pbft块，只有主节点能发送，并只能发送一次
func (node *Node) transactionConsensus() {
	cycle := time.NewTicker(2 * time.Second)

	for {
		//如果没进到pbft共识，或者进入了但不是主节点，则不发送共识
		if node.PoP != 1 || node.NodeID != node.View.PrimaryID {
			continue
		}
		select {
		case <-cycle.C:
			if node.CurrentState != nil && node.CurrentState.CurrentStage != consensus.Idle { // 不是并行的共识,因此一旦检测到当前节点已经在共识了,就不能再启动一轮新的共识
				continue
			}

			if len(node.WaitingTransactions) >= MinAccumulatedTx { // 情况一：主节点搜集到了来自客户端足够数量的请求,可以组装一个区块开始共识
				node.WaitingTransactionsMutex.Lock()
				loglogrus.Log.Infof("当前节点(%s)收集的交易数量为(%d),可以构成一个区块\n", node.NodeName, len(node.WaitingTransactions))
				prePrepareMsg := node.CurrentState.StartConsensus(node.BlockchainInfo.PrevHash, node.BlockchainInfo.Height, node.NodeID, node.NodeName, node.WaitingTransactions, node.prvKey) //根据获取的客户端request消息,产生新一轮共识需要使用的prePrepareMsg和State对象(将request消息记录到State对象中)
				if prePrepareMsg != nil {
					// 附加自己对区块的数字签名
					prePrepareMsg.Block.DigitalSignature(prePrepareMsg.Block.BlockID, node.prvKey)
					prePrepareMsg.FinalMsg = false
					node.BroadcasttoCommission(prePrepareMsg, "/preprepare") //向其他节点广播新产生的pre-prepare
					loglogrus.Log.Infof("当前节点id:(%s) 已完成 Pre-prepare阶段\n", node.NodeName)
				}

				// 清空收集的交易
				node.WaitingTransactions = make([]block.Transaction, 0)
				node.WaitingTransactionsMutex.Unlock()

			} else if node.CurrentState != nil && len(node.WaitingTransactions) != 0 && time.Now().Sub(node.LastConsensusFinTime) > MaxWaitingTx { // 情况二: 主节点迟迟得不到足够数量的客户端请求,因此在规定时间间隔后主动启动一次共识

				node.WaitingTransactionsMutex.Lock()
				loglogrus.Log.Infof("当前节点(%s)收集的交易数量为(%d),不足以构成一个区块,但是到达了规定的共识间隔,因此主动发起一轮共识\n", node.NodeName, len(node.WaitingTransactions))
				prePrepareMsg := node.CurrentState.StartConsensus(node.BlockchainInfo.PrevHash, node.BlockchainInfo.Height, node.NodeID, node.NodeName, node.WaitingTransactions, node.prvKey) //根据获取的客户端request消息,产生新一轮共识需要使用的prePrepareMsg和State对象(将request消息记录到State对象中)
				if prePrepareMsg != nil {
					// 附加自己对区块的数字签名
					prePrepareMsg.Block.DigitalSignature(prePrepareMsg.Block.BlockID, node.prvKey)
					prePrepareMsg.FinalMsg = false
					node.BroadcasttoCommission(prePrepareMsg, "/preprepare") //向其他节点广播新产生的pre-prepare
					loglogrus.Log.Infof("当前节点id:(%s) 已完成 Pre-prepare阶段\n", node.NodeName)
				}
				// 清空收集的交易
				node.WaitingTransactions = make([]block.Transaction, 0)
				node.WaitingTransactionsMutex.Unlock()
			} else if node.CurrentState != nil && len(node.WaitingTransactions) == 0 && time.Now().Sub(node.LastConsensusFinTime) > MaxWaitingTx { // 情况三: 既没有收集到足够数量的请求,也没有达到规定的时间间隔
				//构建一个空的块
				loglogrus.Log.Infof("当前节点(%s) 收集的交易数量为0, 且到达了规定的共识间隔, 因此主动发起一轮共识\n", node.NodeName)
				prePrepareMsg := node.CurrentState.StartConsensus(node.BlockchainInfo.PrevHash, node.BlockchainInfo.Height, node.NodeID, node.NodeName, []block.Transaction{}, node.prvKey)
				if prePrepareMsg != nil {
					prePrepareMsg.Block.DigitalSignature(prePrepareMsg.Block.BlockID, node.prvKey)
					prePrepareMsg.FinalMsg = false
					node.BroadcasttoCommission(prePrepareMsg, "/preprepare") //向其他节点广播新产生的pre-prepare
					loglogrus.Log.Infof("当前节点id:(%s) 已完成 Pre-prepare阶段\n", node.NodeName)
				}
			}
		default:
			continue
		}
	}
}

// 要等进入pbft后才能开始的，主节点根据获取的客户端requestMsg,开启新一轮pbft共识(即产生pre-prepare消息并广播给其他共识节点)
func (node *Node) GetReq(reqMsg *consensus.RequestMsg) error {
	loglogrus.Log.Infof("接收的Requst Msg: ClientID: %s, Timestamp: %d, From: %s, To:%s,Value:%d\n", reqMsg.Tx.ClientID, reqMsg.Tx.Timestamp, reqMsg.Tx.From, reqMsg.Tx.To, reqMsg.Tx.Value)

	// Create a new state for the new consensus.
	if node.CurrentState == nil {
		err := node.createStateForNewConsensus() //初次运行，主节点需要为当前视图创建一个State对象
		if err != nil {
			return err
		}
	}

	TID := int(reqMsg.Tx.TxID[len(reqMsg.Tx.TxID)-1])%(s) + 1
	if TID != int(node.View.CommissionID) {
		return nil
	}

	node.WaitingTransactionsMutex.Lock()
	node.WaitingTransactions = append(node.WaitingTransactions, *reqMsg.Tx)
	node.WaitingTransactionsMutex.Unlock()

	node.MsgBuffer.ReqMsgs.DelReqMsg(reqMsg.Hash()) //主节点删除消息池中的requestMsg(因为包含此请求的交易已经被存储)

	return nil
}

// GetPrePrepare can be called when the node's CurrentState is nil.
// Consensus start procedure for normal participants.
// 副本节点根据从主节点获取的pre-prepare消息,创建针对此pre-prepareMsg包含的requestMsg的State对象,同时产生prepare消息,最后将prepareMsg广播发送给其他共识节点
func (node *Node) GetPrePrepare(prePrepareMsg *consensus.PrePrepareMsg) error {
	loglogrus.Log.Infof("接收的Pre-prepare Msg: SenderName: %s, SenderID: %x, BlockID: %x\n", prePrepareMsg.NodeName,
		prePrepareMsg.NodeID, prePrepareMsg.Block.BlockID)

	if node.PoP == 2 && !prePrepareMsg.FinalMsg {
		return nil
	}

	if node.CurrentState == nil {
		err := node.createStateForNewConsensus() //初次运行，副本节点需要为当前视图创建一个State对象
		if err != nil {
			return err
		}
	}

	prePareMsg, err := node.CurrentState.PrePrepare(prePrepareMsg, node.NodeID, node.NodeName) //处理本次传入的pre-prepare消息,产生prepare阶段消息,同时将pre-prepare消息中的request消息记录到State对象中
	if err != nil {
		return err
	}

	if prePareMsg != nil {
		// Attach node ID to the message
		prePareMsg.NodeName = node.NodeName //追加自己的NodeID添加到prepareMsg消息中
		if node.PoP == 1 {
			prePareMsg.FinalMsg = false
		} else if node.PoP == 2 {
			prePareMsg.FinalMsg = true
		}

		// 附加上自己的数字签名
		if prePareMsg.Block.DigitalSignature(prePareMsg.Block.BlockID, node.prvKey) != nil {
			loglogrus.Log.Infof("当前节点id:%s 已完成 Pre-prepare阶段\n", node.NodeName)
			go node.BroadcasttoCommission(prePareMsg, "/prepare")               //将prepareMsg广播发送给对应commission里面的其他共识节点
			node.MsgBuffer.PrePrepareMsgs.DelPPMsg(prePrepareMsg.Block.BlockID) //副本节点删除消息池中的pre-prepare消息(因为此消息已经被State对象记录)
		}
	}

	return nil
}

// 节点收集其他共识节点发送的prepareMsg,一旦收到的prepareMsg 数目大于等于 2*f 就可以组建commit消息,并广播给其他共识节点
func (node *Node) GetPrepare(prepareMsg *consensus.VoteMsg) error {
	loglogrus.Log.Infof("当前节点(%s) 接收的Prepare Msg: NodeName: %s\n", node.NodeName, prepareMsg.NodeName)
	if node.PoP == 2 && !prepareMsg.FinalMsg {
		return nil
	}
	commitMsg, err := node.CurrentState.Prepare(prepareMsg, node.prvKey, node.NodeID, node.NodeName) //处理本次传入的prepare消息
	if err != nil {
		return err
	}

	if commitMsg != nil { //如果prepare共识阶段目标已达成,将组建的commit消息广播发送给其他共识节点
		// Attach node ID to the message
		commitMsg.NodeName = node.NodeName
		if node.PoP == 1 {
			commitMsg.FinalMsg = false
		} else if node.PoP == 2 {
			commitMsg.FinalMsg = true
		}

		// 附加上自己的数字签名
		if commitMsg.Block.DigitalSignature(commitMsg.Block.BlockID, node.prvKey) != nil {

			loglogrus.Log.Infof("当前节点Name:%s 已完成 Prepare阶段", node.NodeName)
			node.BroadcasttoCommission(commitMsg, "/commit")
			node.MsgBuffer.PrepareMsgs.DelAllPreMsg() //当前节点删除消息池中的所有prepare消息(因为消息已经被State对象记录)
			return utils.MSGENOUGH
		}
	}

	return nil
}

// 节点收集其他共识节点发送的commitMsg,一旦收到的commitMsg 数目大于等于 2*f 就可以组建reply消息,发送给主节点
func (node *Node) GetCommit(commitMsg *consensus.VoteMsg) error {
	loglogrus.Log.Infof("当前节点(%s) 接收的Commit Msg: NodeName: %s\n", node.NodeName, commitMsg.NodeName)

	if node.PoP == 2 && !commitMsg.FinalMsg {
		return nil
	}

	finPBFTMsg, err := node.CurrentState.Commit(commitMsg, node.prvKey, node.NodeID, node.NodeName) //处理本次传入的commit消息
	if err != nil {
		return err
	}

	if finPBFTMsg != nil {
		//如果commit共识阶段目标已达成,将finPBFTMsgg消息广播发送主节点
		// // Save the last version of committed messages to node.
		// node.CommittedMsgs = append(node.CommittedMsgs, committedMsg) //将完成共识的request消息添加到node.CommittedMsgs消息池中

		// 清空State对象本次共识所缓存的除了commitLog外的log消息(node.CommittedMsgs已经记录了完成共识的request消息)
		node.CurrentState.MsgLogs.ReqMsg = nil
		node.CurrentState.MsgLogs.PrepareMsgs = make(map[common.NodeID]consensus.VoteMsg)
		node.CurrentState.MsgLogs.CommitMsgs = make(map[common.NodeID]consensus.VoteMsg)

		loglogrus.Log.Infof("当前节点id:(%s) 已完成 Commit阶段", node.NodeName)
		if node.PoP == 1 {
			finPBFTMsg.FinalMsg = false
		} else if node.PoP == 2 {
			finPBFTMsg.FinalMsg = true
			node.FinalBlock = commitMsg.Block
		}

		if node.NodeName != node.View.PrimaryName { //副本节点已经完成共识
			node.Reply(finPBFTMsg)                          //发送finPBFTMsg消息给主节点
			node.CurrentState.CurrentStage = consensus.Idle //重新等待下一次共识开始
			node.PoP = 2
		}
		if node.PoP == 1 && node.NodeName == node.View.PrimaryName { //主节点已经完成共识
			// node.resolveFinPBFTMsg([]pbft.FinPBFTMsg{*finPBFTMsg})
			jsonMsg, err := json.Marshal(finPBFTMsg)
			if err != nil {
				return err
			}
			send(node.NodeNameTable[node.View.PrimaryName]+"/reply", jsonMsg)
		}
		if node.PoP == 2 && node.NodeName == node.View.PrimaryName { //主节点已经完成共识
			node.handleFinalCommissionReply([]pbft.FinPBFTMsg{*finPBFTMsg})
		}
		node.TempBlock = commitMsg.Block

		node.MsgBuffer.CommitMsgs.DelAllCommitMsg() //当前节点删除消息池中的所有commit消息(因为消息已经被State对象记录)
		return utils.MSGENOUGH
	}

	return nil
}

// func (node *Node) GetReply(msg *pbft.FinPBFTMsg) (pbft.PBFTBlock, error) {
// 	//在reply中，会验证所有的区块签名，然后向最终组委会发送PBFTBlock
// 	if node.PoP == 2 && !msg.FinalMsg {
// 		return pbft.PBFTBlock{}, errors.New("不是最终委员会主节点，不能处理reply消息")
// 	}
// 	return node.CurrentState.Reply(msg) //处理本次传入的 reply 消息
// }

// 为需要进行共识的客户端的request提供 State对象(包含当前viewID/SequenceID)
func (node *Node) createStateForNewConsensus() error {
	// Check if there is an ongoing consensus process.
	if node.CurrentState != nil {
		return errors.New("another consensus is ongoing")
	}

	// Create a new state for this new consensus process in the Primary
	node.CurrentState = consensus.CreateState(node.View.CommissionID, node.NodeName, node.NodeID, node.View.CommissionNodes[node.View.CommissionID])

	return nil
}

// ////////////////////////////////////////////////////////////////////////////////////////////////////////////////最终共识
// 最终委员会主节点收集所有委员会主节点发送的PBFTBlock消息,并进行验证，当收集所有委员会的区块后，合成最终块，然后在最终委员会内部执行pbft共识，然后广播最终块
// 1. 最终委员会主节点收集所有委员会主节点发送的PBFTBlock消息
func (node *Node) handlePBFTBlockFromCommission(pbftBlock pbft.PBFTBlock) error {
	// 检查是否是最终委员会主节点
	if node.NodeID != node.View.FinalCommissionMainNode {
		return nil
	}

	node.FinalCommissionMutex.Lock()
	defer node.FinalCommissionMutex.Unlock()

	// 初始化最终共识处理器
	if node.FinalConsensusProcessor == nil {
		node.FinalConsensusProcessor = final.NewFinalConsensus(node.BlockchainInfo.WorldState)
	}

	// 验证PBFTBlock
	if !node.FinalConsensusProcessor.ValidateCommissionBlock(&pbftBlock) {
		return errors.New("PBFTBlock验证失败")
	}

	// 添加到最终共识处理器
	node.FinalConsensusProcessor.AddCommissionBlock(pbftBlock.CommissionID, &pbftBlock)
	loglogrus.Log.Infof("收到委员会%d的PBFTBlock，当前已收集%d个委员会的区块",
		pbftBlock.CommissionID, len(node.FinalConsensusProcessor.GetAllCommissionIDs()))

	// 检查是否收集完所有委员会的区块
	if node.FinalConsensusProcessor.IsAllCommissionsCollected(s) { // s-1个委员会（包括最终委员会自己）
		// 生成最终块并开始PBFT共识
		return node.startFinalCommissionConsensus()
	}

	return nil
}

// 开始最终委员会内部PBFT共识
func (node *Node) startFinalCommissionConsensus() error {
	// 合成最终块
	finalBlock := node.FinalConsensusProcessor.MergeFinalBlock(
		node.BlockchainInfo.PrevHash,
		uint64(node.BlockchainInfo.Height+1))

	// 创建PrePrepare消息
	prePrepareMsg := &consensus.PrePrepareMsg{
		CommissionID: node.View.FinalCommissionID,
		NodeName:     node.NodeName,
		NodeID:       node.NodeID,
		Block:        finalBlock,
	}

	// 附加自己对区块的数字签名
	if prePrepareMsg.Block.DigitalSignature(prePrepareMsg.Block.BlockID, node.prvKey) != nil {
		prePrepareMsg.FinalMsg = true

		// 在最终委员会内部广播PrePrepare消息
		loglogrus.Log.Infof("最终委员会主节点开始PBFT共识，广播PrePrepare消息")
		node.CurrentState.CurrentStage = consensus.PrePrepared
		go node.BroadcasttoFinalCommission(prePrepareMsg, "/preprepare")
		node.resolvePrePrepareMsg([]consensus.PrePrepareMsg{*prePrepareMsg})
		return nil
	}
	return nil
}

// 2. 最终委员会主节点收集reply消息
func (node *Node) handleFinalCommissionReply(replyMsg []pbft.FinPBFTMsg) error {
	// 检查是否是最终委员会主节点
	if node.NodeID != node.View.FinalCommissionMainNode {
		return nil
	}

	node.FinalCommissionMutex.Lock()
	defer node.FinalCommissionMutex.Unlock()

	// 初始化存储
	if node.FinalCommissionReplies == nil {
		node.FinalCommissionReplies = make(map[common.NodeID]pbft.FinPBFTMsg)
	}

	// 存储reply消息
	for _, msg := range replyMsg {
		if node.PoP == 2 && !msg.FinalMsg {
			continue
		}
		node.FinalCommissionReplies[msg.NodeID] = msg
		loglogrus.Log.Infof("收到最终委员会节点%x的reply，当前已收集%d个reply",
			msg.NodeID, len(node.FinalCommissionReplies))
	}

	// 检查是否收集到足够的reply消息
	if len(node.FinalCommissionReplies) >= f+1 {
		// 检查FinalBlock是否为空
		if node.FinalBlock == nil {
			loglogrus.Log.Errorf("[Network] 节点%s的FinalBlock为空，无法创建最终区块消息", node.NodeName)
			return fmt.Errorf("final block is nil, cannot create final block message")
		}

		// 广播最终块给所有节点
		finalBlockMsg := &final.FinalBlockMsg{
			NodeName: node.NodeName,
			NodeID:   node.NodeID,
			Block:    node.FinalBlock,
		}

		// 打印最终区块信息
		loglogrus.Log.Infof("[Network] 节点%s准备广播最终区块，高度=%d，交易数量=%d",
			node.NodeName, node.FinalBlock.Height, len(node.FinalBlock.Transactions))

		// 使用goroutine避免阻塞当前函数
		go node.Broadcast(finalBlockMsg, "/finalBlock")

		// 本地也处理最终区块
		go node.handleFinalBlock(finalBlockMsg)
	}

	return nil
}

// 所有节点接收最终块并加入到本地区块链中
func (node *Node) handleFinalBlock(finalBlockMsg *final.FinalBlockMsg) error {
	loglogrus.Log.Infof("[Network] 节点%s接收到最终区块，准备进入新的共识轮次", node.NodeName)

	// 添加空值检查
	if finalBlockMsg == nil || finalBlockMsg.Block == nil {
		loglogrus.Log.Errorf("[Network] 节点%s接收到的最终区块消息为空", node.NodeName)
		return fmt.Errorf("received null final block message")
	}

	// 检查BlockchainInfo是否初始化
	if node.BlockchainInfo == nil {
		loglogrus.Log.Errorf("[Network] 节点%s的BlockchainInfo未初始化", node.NodeName)
		return fmt.Errorf("blockchain info not initialized")
	}

	// 打印执行区块前的世界状态
	loglogrus.Log.Infof("[Network] 节点%s在执行最终区块前的世界状态:", node.NodeName)
	node.BlockchainInfo.WorldState.PrintWorldState()

	// 打印区块基本信息
	loglogrus.Log.Infof("[Network] 最终区块信息: 高度=%d, 前一个区块哈希=%s, 区块哈希=%s",
		finalBlockMsg.Block.Height, finalBlockMsg.Block.PreviousHash.Hex(), finalBlockMsg.Block.BlockID.Hex())

	// 添加区块到区块链
	success := node.BlockchainInfo.OnNewBlockReceived(finalBlockMsg.Block)
	if !success {
		loglogrus.Log.Errorf("[Network] 节点%s添加最终区块失败", node.NodeName)
		return fmt.Errorf("failed to add final block to blockchain")
	}

	//进入下一轮共识
	//根据新块的交易去除本地的请求池中相同的交易
	for _, tx := range finalBlockMsg.Block.Transactions {
		node.MsgBuffer.ReqMsgs.DelReqMsg(tx.TxID)
	}

	// 重置状态
	node.PoP = 0
	node.CurrentState = nil
	node.createStateForNewConsensus()
	node.MsgBuffer.PrePrepareMsgs.DelAllPPMsg()
	node.MsgBuffer.PrepareMsgs.DelAllPreMsg()
	node.MsgBuffer.CommitMsgs.DelAllCommitMsg()
	node.MsgBuffer.FinPBFTMsgs.DelAllRyMsg()
	node.MsgBuffer.PBFTBlockMsgs.DelAllRyMsg()
	node.MsgBuffer.MiningResultMsgs.DelAllMiningResult()
	node.MsgBuffer.CommissionMenuMsgs.DelAllCommissionMenu()

	//临时变量也清空
	node.TempBlock = nil
	node.FinalBlock = nil
	node.FinalConsensusProcessor = nil
	node.FinalCommissionMutex = sync.RWMutex{}
	node.FinalCommissionReplies = make(map[common.NodeID]pbft.FinPBFTMsg)

	node.ReceivedMenus = make(map[string]int)
	node.MenuCache = make(map[string]pow.CommissionMenuMsg)
	node.View = &View{}

	// 确保委员会ID重置为0
	node.View.CommissionID = 0

	loglogrus.Log.Infof("[Network] 节点%s状态已重置，准备开始新一轮PoW挖矿", node.NodeName)

	//重新开始挖矿
	node.PowMachine.State.EpochRandomness = node.BlockchainInfo.BlocksByHash[node.BlockchainInfo.PrevHash].EpochRandomness
	go node.PowMachine.StartMining()

	return nil
}

//////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// 消息接收与调度
func (node *Node) dispatchMsg() {
	for {
		select {
		case msg := <-node.MsgEntrance: //将获取的消息存到对应的消息池中
			err := node.routeMsg(msg)
			if err != nil {
				loglogrus.Log.Errorln(err)
				// TODO: send err to ErrorChannel
			}
		case <-node.Alarm: //定期启动新一轮共识(结合当前消息池和共识状态),通过从消息池中取出消息进行共识
			err := node.routeMsgWhenAlarmed()
			if err != nil {
				loglogrus.Log.Errorln(err)
				// TODO: send err to ErrorChannel
			}
		}
	}
}

// 将不同类型的消息添加到各自的消息池中
func (node *Node) routeMsg(msg interface{}) []error {
	switch msg.(type) {
	case *consensus.RequestMsg: //收到客户端的request消息

		reqMsg, ok := msg.(*consensus.RequestMsg)

		if ok {
			node.MsgBuffer.ReqMsgs.AddReqMsg(*reqMsg)
		}
		//zapConfig.SugarLogger.Debugf("requestMsgPool --- clientID:%s,req:%v", reqMsg.ClientID, node.MsgBuffer.ReqMsgs.GetReqMsgByClientID(reqMsg.ClientID))
	case *consensus.PrePrepareMsg: //收到主节点的pre-prepare消息

		ppMsg, ok := msg.(*consensus.PrePrepareMsg)
		if ok {
			node.MsgBuffer.PrePrepareMsgs.AddPPMsg(*ppMsg)
		}
		//zapConfig.SugarLogger.Debugf("PrePrepareMsgPool --- digest:%s,req:%v", ppMsg.Digest, node.MsgBuffer.PrePrepareMsgs.GetPPMsgByDigest(ppMsg.Digest))
	case *consensus.VoteMsg: //收到其他节点的PrepareMsg/CommitMsg消息
		loglogrus.Log.Infof("[network] 当前节点(%s)接收到 VoteMsg , MsgType:%v ,来源节点(%s)\n", node.NodeName, msg.(*consensus.VoteMsg).MsgType, msg.(*consensus.VoteMsg).NodeName)
		if msg.(*consensus.VoteMsg).MsgType == consensus.PrepareMsg { //收到PrepareMsg消息

			preMsg, ok := msg.(*consensus.VoteMsg)
			if ok {
				node.MsgBuffer.PrepareMsgs.AddPreMsg(*preMsg)
			}

		} else if msg.(*consensus.VoteMsg).MsgType == consensus.CommitMsg { //收到CommitMsg消息
			cmMsg, ok := msg.(*consensus.VoteMsg)
			if ok {
				node.MsgBuffer.CommitMsgs.AddCommitMsg(*cmMsg)
			}
		}

	case *pbft.FinPBFTMsg:

		ryMsg, ok := msg.(*pbft.FinPBFTMsg)
		if ok {
			node.MsgBuffer.FinPBFTMsgs.AddRyMsg(*ryMsg)
		}
		//zapConfig.SugarLogger.Debugf("ReplyMsgPool --- clientID:%s,req:%v", ryMsg.ClientID, node.MsgBuffer.ReplyMsgs.GetRyMsgByClientID(ryMsg.NodeID))
	case *pbft.PBFTBlock:
		pbftBlock, ok := msg.(*pbft.PBFTBlock)
		if ok {
			node.MsgBuffer.PBFTBlockMsgs.AddRyMsg(*pbftBlock)
		}
		//zapConfig.SugarLogger.Debugf("PBFTBlockPool --- clientID:%s,req:%v", pbftBlock.ClientID, node.MsgBuffer.PBFTBlockPool.GetPBFTBlockByClientID(pbftBlock.ClientID))
	case *pow.MiningResultMsg:
		mrMsg, ok := msg.(*pow.MiningResultMsg)
		if ok {
			node.MsgBuffer.MiningResultMsgs.AddMiningResult(*mrMsg)
			// node.acceptPow(*mrMsg)
		}
		//zapConfig.SugarLogger.Debugf("MiningResultMsgPool --- clientID:%s,req:%v", mrMsg.ClientID, node.MsgBuffer.MiningResultMsgs.GetMiningResultByClientID(mrMsg.ClientID))

	case *pow.CommissionMenuMsg:
		// loglogrus.Log.Infof("[Network] 节点%s收到来自%s的委员会目录", node.NodeName, msg.(*pow.CommissionMenuMsg).NodeID)
		cmMsg, ok := msg.(*pow.CommissionMenuMsg)
		if ok {
			loglogrus.Log.Infof("[Network] 节点%s收到委员会目录并加入仓库中", node.NodeName)
			node.MsgBuffer.CommissionMenuMsgs.AddCommissionMenu(*cmMsg)
			// 直接处理每个收到的委员会消息，不需要等待alarm
			// go node.onReceiveCommissionMenu(*cmMsg)
		}
		//zapConfig.SugarLogger.Debugf("CommissionMenuMsgPool --- clientID:%s,req:%v", cmMsg.ClientID, node.MsgBuffer.CommissionMenuMsgs.GetCommissionMenuByClientID(cmMsg.ClientID))

	case *pow.MiningResultMsgReply:
		mrrMsg, ok := msg.(*pow.MiningResultMsgReply)
		if ok {
			node.initCommissionID(*mrrMsg)
		}
	case *final.FinalBlockMsg:
		fbmMsg, ok := msg.(*final.FinalBlockMsg)
		if ok {
			node.handleFinalBlock(fbmMsg)
		}

	}

	return nil
}

// 定时扫描所有的消息池,根据当前共识状态决定是否处理
func (node *Node) routeMsgWhenAlarmed() []error {
	if node.PoP == 0 {

		if node.MsgBuffer.MiningResultMsgs.MsgNum() != 0 {
			msgs := node.MsgBuffer.MiningResultMsgs.GetAllMiningResult()
			// for i := 0; i < node.MsgBuffer.MiningResultMsgs.MsgNum(); i++ {
			// 	node.MsgBuffer.MiningResultMsgs.DelMiningResult(msgs[i].NodeID)
			// }
			node.MsgDelivery <- msgs
		}

		if node.MsgBuffer.CommissionMenuMsgs.MsgNum() != 0 {
			msgs := node.MsgBuffer.CommissionMenuMsgs.GetAllCommissionMenu()
			// loglogrus.Log.Infof("[Network] 节点%s将委员会目录从仓库中取出并验证", node.NodeName)
			for i := 0; i < node.MsgBuffer.CommissionMenuMsgs.MsgNum(); i++ {
				node.MsgBuffer.CommissionMenuMsgs.DelCommissionMenu(msgs[i].NodeID)
			}
			node.MsgDelivery <- msgs
		}

	} else {
		if node.CurrentState == nil || node.CurrentState.CurrentStage == consensus.Idle { //还未开始共识

			// 主节点负责读取request消息池
			if node.MsgBuffer.ReqMsgs.MsgNum() != 0 {
				//是主节点才能获得request消息池中的request消息
				if node.NodeID == node.View.PrimaryID {
					msgs := node.MsgBuffer.ReqMsgs.GetAllReqMsg()

					// for i := 0; i < node.MsgBuffer.ReqMsgs.MsgNum(); i++ {
					// 	loglogrus.Log.Infof("[Network] 节点%s删除RequestMsg, TxHash: %s", node.NodeName, msgs[i].TxHash.Hex())
					// 	node.MsgBuffer.ReqMsgs.DelReqMsg(msgs[i].TxHash)
					// }

					node.MsgDelivery <- msgs
				}

			}
			// 副本节点负责读取pre-prepare消息池
			if node.MsgBuffer.PrePrepareMsgs.MsgNum() != 0 {

				msgs := node.MsgBuffer.PrePrepareMsgs.GetAllPPMsg()

				for i := 0; i < node.MsgBuffer.PrePrepareMsgs.MsgNum(); i++ {
					node.MsgBuffer.PrePrepareMsgs.DelPPMsg(msgs[i].Block.BlockID)
					//zapConfig.SugarLogger.Debugf("消息扫描  PrePrepareMsg ---  Digest: %s, SequenceID: %d\n", msgs[i].Digest, msgs[i].SequenceID)
				}
				node.MsgDelivery <- msgs
			}
			if node.PoP == 2 && node.View.CommissionID == 1 {
				msgs := node.MsgBuffer.PBFTBlockMsgs.GetAllRyMsg()
				for i := 0; i < node.MsgBuffer.PBFTBlockMsgs.MsgNum(); i++ {
					node.MsgBuffer.PBFTBlockMsgs.DelRyMsg(msgs[i].CommissionID)
				}
				node.MsgDelivery <- msgs
			}

		} else { //正处于pbft共识阶段中
			switch node.CurrentState.CurrentStage {
			case consensus.PrePrepared: //刚刚完成pbft的pre-prepare阶段,需要进入prepare阶段,取出MsgBuffer.PrepareMsgs缓存池中的全部消息，输入到node.MsgDelivery管道

				if node.MsgBuffer.PrepareMsgs.MsgNum() >= 2*f { //必须保证当前节点收集到了至少 2*f 个节点的PrepareMsg

					//zapConfig.SugarLogger.Debugf("消息扫描 len of PrepareMsg:%d", node.MsgBuffer.PrepareMsgs.MsgNum())
					msgs := node.MsgBuffer.PrepareMsgs.GetAllPreMsg()

					for i := 0; i < node.MsgBuffer.PrepareMsgs.MsgNum(); i++ {
						node.MsgBuffer.PrepareMsgs.DelPreMsg(msgs[i].NodeName)
						//zapConfig.SugarLogger.Debugf("消息扫描  PrepareMsg ---  Digest: %s, SequenceID: %d NodeID: %s \n", msgs[i].Digest, msgs[i].SequenceID, msgs[i].NodeID)
					}

					node.MsgDelivery <- msgs
				}

			case consensus.Prepared: //刚刚完成pbft的prepare阶段,需要进入commit阶段,取出MsgBuffer.CommitMsgs缓存池中的全部消息，输入到node.MsgDelivery管道

				if node.MsgBuffer.CommitMsgs.MsgNum() >= 2*f { //必须保证当前节点收集到了至少 2*f 个节点的CommitMsg
					msgs := node.MsgBuffer.CommitMsgs.GetAllCmMsg()

					for i := 0; i < node.MsgBuffer.CommitMsgs.MsgNum(); i++ {
						node.MsgBuffer.CommitMsgs.DelCommitMsg(msgs[i].NodeName)
						//zapConfig.SugarLogger.Debugf("消息扫描  CommitMsg ---  Digest: %s, SequenceID: %d NodeID: %s \n", msgs[i].Digest, msgs[i].SequenceID, msgs[i].NodeID)

					}

					node.MsgDelivery <- msgs
				}
			case consensus.Committed: //完成了pbft的commit阶段,需要进入reply阶段,取出MsgBuffer.ReplyMsgs缓存池中的全部消息，输入到node.MsgDelivery管道
				//zapConfig.SugarLogger.Debugf("当前共识状态为:consensus.Committed,消息数为%d", node.MsgBuffer.ReplyMsgs.MsgNum())

				if node.MsgBuffer.FinPBFTMsgs.MsgNum() >= f+1 { //必须保证当前主节点收集到了至少 f+1 个节点的ReplyMsg(可以是主节点自己的reply)
					msgs := node.MsgBuffer.FinPBFTMsgs.GetAllRyMsg()

					for i := 0; i < node.MsgBuffer.FinPBFTMsgs.MsgNum(); i++ {
						node.MsgBuffer.FinPBFTMsgs.DelRyMsg(msgs[i].NodeID)
						//zapConfig.SugarLogger.Debugf("消息扫描  ReplyMsg --- Reply Msg: %s by %s\n", msgs[i].Result, msgs[i].NodeID)

					}

					node.MsgDelivery <- msgs
				}

			}
		}

		return nil
	}
	return nil
}

// (被定时器触发)循环从node.MsgDelivery管道中取出消息,进行分类处理
func (node *Node) resolveMsg() {
	for {
		// Get buffered messages from the dispatcher.
		msgs := <-node.MsgDelivery

		switch msgs.(type) {
		case []consensus.RequestMsg: //client发送的request消息

			// for _, v := range msgs.([]*consensus.RequestMsg) {
			// 	zapConfig.SugarLogger.Debugf("准备处理RequestMsg ---  ClientID: %s, Operation: %s, SequenceID: %d\n", v.ClientID, v.Operation, v.SequenceID)
			// }

			var tempMsgs []consensus.RequestMsg = msgs.([]consensus.RequestMsg)

			errs := node.resolveRequestMsg(tempMsgs) // 主节点根据此request消息产生pre-prepare消息并广播给其他共识节点
			if len(errs) != 0 {
				for _, err := range errs {
					fmt.Println(err)
				}
				// TODO: send err to ErrorChannel
			}
		case []consensus.PrePrepareMsg: //pbft一阶段产生的PrePrepareMsg消息
			var tempMsgs []consensus.PrePrepareMsg = msgs.([]consensus.PrePrepareMsg)

			errs := node.resolvePrePrepareMsg(tempMsgs) // 副本节点根据此Pre-PrepareMsg消息,生成共识处理器以及prepareMsg并进行广播
			if len(errs) != 0 {
				for _, err := range errs {
					fmt.Println(err)
				}
				// TODO: send err to ErrorChannel
			}
		case []consensus.VoteMsg: //pbft二三阶段产生的PrepareMsg消息和CommitMsg消息

			var tempMsgs []consensus.VoteMsg = msgs.([]consensus.VoteMsg)
			if len(tempMsgs) == 0 {
				break
			}

			//判断voteMsg到底是PrepareMsg消息还是CommitMsg消息,分类处理
			if tempMsgs[0].MsgType == consensus.PrepareMsg {
				errs := node.resolvePrepareMsg(tempMsgs) // 节点根据收集到的prepareMsg,生成commitMsg进行广播
				if len(errs) != 0 {
					for _, err := range errs {
						fmt.Println(err)
					}
					// TODO: send err to ErrorChannel
				}
			} else if tempMsgs[0].MsgType == consensus.CommitMsg {
				errs := node.resolveCommitMsg(tempMsgs) // 节点根据收集到的commitMsg,生成replyMsg发送给主节点(主节点自己也会给自己发送一份)
				if len(errs) != 0 {
					for _, err := range errs {
						fmt.Println(err)
					}
					// TODO: send err to ErrorChannel
				}
			}
		case []pbft.FinPBFTMsg: //pbft完成共识的reply消息
			if node.PoP == 1 {
				errs := node.resolveFinPBFTMsg(msgs.([]pbft.FinPBFTMsg))
				if len(errs) != 0 {
					for _, err := range errs {
						fmt.Println(err)
					}
					// TODO: send err to ErrorChannel
				}
			} else if node.PoP == 2 {
				errs := node.handleFinalCommissionReply(msgs.([]pbft.FinPBFTMsg))
				if errs != nil {
					fmt.Println(errs)
				}
			}
		case []pbft.PBFTBlock: //pbft完成共识的PBFTBlock消息
			if node.PoP == 2 && node.View.CommissionID == 1 {
				for _, msg := range msgs.([]pbft.PBFTBlock) {
					errs := node.handlePBFTBlockFromCommission(msg)
					if errs != nil {
						fmt.Println(errs)
					}
				}
			}
		case []pow.MiningResultMsg: //pow完成共识的miningResult消息
			errs := node.resolveMiningResultMsg(msgs.([]pow.MiningResultMsg))
			if len(errs) != 0 {
				for _, err := range errs {
					fmt.Println(err)
				}
			}
		case []pow.CommissionMenuMsg: //pow完成共识的miningResultMsgReply消息
			errs := node.resolveCommissionMenuMsg(msgs.([]pow.CommissionMenuMsg))
			if len(errs) != 0 {
				for _, err := range errs {
					fmt.Println(err)
				}
			}
		}
	}
}

// 每经过ResolvingTimeDuration时长,产生node.Alarm信号
func (node *Node) alarmToDispatcher() {
	for {
		time.Sleep(ResolvingTimeDuration)
		node.Alarm <- true

	}
}

// 处理传入的所有RequestMsg,为每一条RequestMsg开启新一轮pbft共识(产生pre-prepare消息并广播给其他共识节点)
func (node *Node) resolveRequestMsg(msgs []consensus.RequestMsg) []error {
	errs := make([]error, 0)

	// Resolve messages
	for _, reqMsg := range msgs {
		err := node.GetReq(&reqMsg)
		if err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) != 0 {
		return errs
	}

	return nil
}

// 处理传入的所有Pre-PrepareMsg,根据Pre-Prepare Msg组建Prepare Msg并广播给其他共识节点
func (node *Node) resolvePrePrepareMsg(msgs []consensus.PrePrepareMsg) []error {
	errs := make([]error, 0)

	// Resolve messages
	for _, prePrepareMsg := range msgs {
		if node.PoP == 1 && prePrepareMsg.FinalMsg {
			continue
		} else if node.PoP == 2 && !prePrepareMsg.FinalMsg {
			continue
		}
		err := node.GetPrePrepare(&prePrepareMsg)
		if err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) != 0 {
		return errs
	}

	return nil
}

// 处理传入的所有PrepareMsg,根据Prepare Msg组建Commit Msg并广播给其他共识节点
func (node *Node) resolvePrepareMsg(msgs []consensus.VoteMsg) []error {
	errs := make([]error, 0)
	// Resolve messages
	for _, prepareMsg := range msgs {
		if node.PoP == 1 && prepareMsg.FinalMsg {
			continue
		} else if node.PoP == 2 && !prepareMsg.FinalMsg {
			continue
		}
		err := node.GetPrepare(&prepareMsg) // 一次传入一个prepareMsg,当凑够2f条时返回utils.MSGENOUGH
		if err == utils.MSGENOUGH {         //需要获取的共识消息数已达到要求
			break
		}
		if err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) != 0 {
		return errs
	}

	return nil
}

// 处理传入的所有Commit Msg,根据Commit Msg组建Reply Msg并广播给其他共识节点
func (node *Node) resolveCommitMsg(msgs []consensus.VoteMsg) []error {
	errs := make([]error, 0)
	// Resolve messages
	for _, commitMsg := range msgs {
		if node.PoP == 1 && commitMsg.FinalMsg {
			continue
		} else if node.PoP == 2 && !commitMsg.FinalMsg {
			continue
		}
		err := node.GetCommit(&commitMsg)
		if err == utils.MSGENOUGH { //需要获取的共识消息数已达到要求
			break
		}
		if err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) != 0 {
		return errs
	}

	return nil
}

// 处理传入的所有FinPBFTMsg,将其中签名合到PBFTBlock的block中，然后发送给最终委员会
func (node *Node) resolveFinPBFTMsg(msgs []pbft.FinPBFTMsg) []error {
	loglogrus.Log.Infof("[Network] 节点%s开始处理%d个FinPBFTMsg", node.NodeName, len(msgs))
	errs := make([]error, 0)
	for _, msg := range msgs {
		if node.PoP == 1 && msg.FinalMsg {
			continue
		} else if node.PoP == 2 && !msg.FinalMsg {
			continue
		}
	}

	// 按BlockID分组收集签名
	signatureMap := make(map[common.Hash][]pbft.FinPBFTMsg)
	for _, msg := range msgs {
		signatureMap[msg.BlockID] = append(signatureMap[msg.BlockID], msg)
	}

	// 处理每个BlockID的签名集合
	for _, finMsgs := range signatureMap {
		// 检查签名数量是否超过c/2
		if len(finMsgs) > f+1 {
			// 创建PBFTBlock
			// 先清空block中的签名
			node.TempBlock.Votes = make([]block.Signature, 0)
			// 将签名加入到block中
			for _, finMsg := range finMsgs {
				node.TempBlock.Votes = append(node.TempBlock.Votes, finMsg.Signature)
			}
			pbftBlock := pbft.PBFTBlock{
				CommissionID: finMsgs[0].CommissionID, // 使用第一个消息的CommissionID
				NodeName:     node.NodeName,
				NodeID:       node.NodeID,
				Block:        node.TempBlock, // 需要从某个地方获取对应的Block
			}
			// 发送给最终委员会
			go node.BroadcasttoFinalCommission(pbftBlock, "/pbftBlock")
			if node.View.CommissionID == 1 {
				//如果自己是最终委员会
				node.handlePBFTBlockFromCommission(pbftBlock)
			}
			node.TempBlock = nil
		}
	}
	loglogrus.Log.Infof("[Network] 节点%s处理%d个FinPBFTMsg完成", node.NodeName, len(msgs))
	//副本主节点将共识状态重置为Idle
	node.CurrentState.CurrentStage = consensus.Idle
	node.PoP = 2

	return errs
}

func (node *Node) resolveMiningResultMsg(msgs []pow.MiningResultMsg) []error {
	errs := make([]error, 0)
	for _, miningResultMsg := range msgs {
		node.acceptPow(miningResultMsg)
	}
	return errs
}

func (node *Node) resolveCommissionMenuMsg(msgs []pow.CommissionMenuMsg) []error {
	errs := make([]error, 0)
	loglogrus.Log.Infof("[Network] 节点%s开始处理%d个委员会目录消息", node.NodeName, len(msgs))
	for _, commissionMenuMsg := range msgs {
		node.onReceiveCommissionMenu(commissionMenuMsg)
	}
	return errs
}
