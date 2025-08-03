package network

// import (
// 	"ELASTICO/Elastico/block"
// 	"ELASTICO/Elastico/common"
// 	"ELASTICO/Elastico/consensus/com"
// 	"encoding/json"
// 	"fmt"
// 	"net/http"
// 	"net/http/httptest"
// 	"sync"
// 	"testing"
// 	"time"
// )

// // 测试配置
// const (
// 	TestShardCount    = 3
// 	TestNodesPerShard = 4
// 	TestTotalNodes    = TestShardCount * TestNodesPerShard
// )

// // 测试单个交易回调函数
// func TestSendTransactionResult(t *testing.T) {
// 	// 创建一个通道用于接收交易结果
// 	resultChan := make(chan com.ExcuteResult, 1)

// 	// 创建一个HTTP服务器模拟客户端
// 	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
// 		if r.URL.Path == "/result" {
// 			var result com.ExcuteResult
// 			err := json.NewDecoder(r.Body).Decode(&result)
// 			if err != nil {
// 				t.Errorf("解析交易结果失败: %v", err)
// 				return
// 			}

// 			// 将结果发送到通道
// 			resultChan <- result

// 			// 返回成功
// 			w.WriteHeader(http.StatusOK)
// 		}
// 	}))
// 	defer server.Close()

// 	// 提取服务器地址，去掉"http://"前缀
// 	serverAddr := server.URL[7:]

// 	// 创建一个测试节点
// 	testNode := createTestNode()

// 	// 创建一个测试交易
// 	tx := &block.Transaction{
// 		From:        "Alice",
// 		To:          "Bob",
// 		Value:       100,
// 		TxID:        common.HexToHash("0x123456789abcdef"),
// 		ClientID:    "TestClient",
// 		CallbackUrl: serverAddr, // 使用测试服务器的地址
// 		Timestamp:   uint64(time.Now().Unix()),
// 	}

// 	// 测试成功的情况
// 	t.Run("Success Transaction", func(t *testing.T) {
// 		// 发送交易结果
// 		testNode.SendTransactionResult(tx, true)

// 		// 等待接收结果，设置超时
// 		select {
// 		case result := <-resultChan:
// 			// 验证结果
// 			if result.Error != "nil" {
// 				t.Errorf("期望错误为nil，但得到: %s", result.Error)
// 			}
// 			if result.Result != tx.TxID.Hex() {
// 				t.Errorf("期望结果为交易ID %s，但得到: %s", tx.TxID.Hex(), result.Result)
// 			}
// 			if result.ClientID != tx.ClientID {
// 				t.Errorf("期望客户端ID为 %s，但得到: %s", tx.ClientID, result.ClientID)
// 			}
// 		case <-time.After(2 * time.Second):
// 			t.Error("接收交易结果超时")
// 		}
// 	})

// 	// 测试失败的情况
// 	t.Run("Failed Transaction", func(t *testing.T) {
// 		// 发送交易结果
// 		testNode.SendTransactionResult(tx, false)

// 		// 等待接收结果，设置超时
// 		select {
// 		case result := <-resultChan:
// 			// 验证结果
// 			if result.Error != "Transaction failed" {
// 				t.Errorf("期望错误为'Transaction failed'，但得到: %s", result.Error)
// 			}
// 			if result.ClientID != tx.ClientID {
// 				t.Errorf("期望客户端ID为 %s，但得到: %s", tx.ClientID, result.ClientID)
// 			}
// 		case <-time.After(2 * time.Second):
// 			t.Error("接收交易结果超时")
// 		}
// 	})

// 	// 测试没有回调URL的情况
// 	t.Run("No Callback URL", func(t *testing.T) {
// 		// 创建没有回调URL的交易
// 		txNoCallback := &block.Transaction{
// 			From:      "Alice",
// 			To:        "Bob",
// 			Value:     100,
// 			TxID:      common.HexToHash("0x123456789abcdef"),
// 			ClientID:  "TestClient",
// 			Timestamp: uint64(time.Now().Unix()),
// 			// 不设置CallbackUrl
// 		}

// 		// 不应该发生panic
// 		testNode.SendTransactionResult(txNoCallback, true)

// 		// 确保没有收到结果
// 		select {
// 		case <-resultChan:
// 			t.Error("不应该收到任何结果")
// 		case <-time.After(1 * time.Second):
// 			// 这是期望的行为
// 		}
// 	})
// }

// // 创建一个测试节点
// func createTestNode() *Node {
// 	// 创建一个简化的节点，只用于测试
// 	node := &Node{
// 		NodeName:      "TestNode",
// 		NodeNameTable: make(map[string]string),
// 		BlockchainInfo: block.NewBlockchain(map[string]uint64{
// 			"Alice": 1000,
// 			"Bob":   500,
// 		}),
// 	}

// 	return node
// }

// // 测试多分片环境下的交易回调
// func TestMultiShardTransactionCallback(t *testing.T) {
// 	// 使用互斥锁保护结果变量
// 	var resultMutex sync.Mutex
// 	receivedResults := make(map[uint64]*com.ExcuteResult)

// 	// 创建多个HTTP服务器模拟客户端，每个分片一个
// 	servers := make([]*httptest.Server, TestShardCount)
// 	serverAddrs := make([]string, TestShardCount)

// 	for i := 0; i < TestShardCount; i++ {
// 		shardID := i // 捕获循环变量
// 		servers[i] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
// 			if r.URL.Path == "/result" {
// 				var result com.ExcuteResult
// 				err := json.NewDecoder(r.Body).Decode(&result)
// 				if err != nil {
// 					t.Errorf("解析交易结果失败: %v", err)
// 					return
// 				}

// 				// 安全地存储结果
// 				resultMutex.Lock()
// 				receivedResults[uint64(shardID)] = &result
// 				resultMutex.Unlock()

// 				// 返回成功
// 				w.WriteHeader(http.StatusOK)
// 				fmt.Fprintf(w, "OK")
// 			}
// 		}))

// 		// 提取服务器地址，去掉"http://"前缀
// 		serverAddrs[i] = servers[i].URL[7:]
// 	}

// 	// 在测试结束时关闭所有服务器
// 	defer func() {
// 		for _, server := range servers {
// 			server.Close()
// 		}
// 	}()

// 	// 创建节点配置
// 	nodeConfigs := make(map[string]string)
// 	for i := 0; i < TestTotalNodes; i++ {
// 		nodeName := fmt.Sprintf("Node%d", i+1)
// 		nodeAddr := fmt.Sprintf("localhost:%d", 9000+i)
// 		nodeConfigs[nodeName] = nodeAddr
// 	}

// 	// 创建所有节点
// 	nodes := make([]*Node, TestTotalNodes)
// 	for i := 0; i < TestTotalNodes; i++ {
// 		nodeName := fmt.Sprintf("Node%d", i+1)

// 		// 创建节点
// 		nodes[i] = NewNode(nodeName, nodeConfigs)

// 		// 初始化账户状态
// 		accounts := map[string]uint64{
// 			"Alice":   1000,
// 			"Bob":     500,
// 			"Charlie": 800,
// 			"Dave":    600,
// 		}

// 		for name, balance := range accounts {
// 			addrKey := fmt.Sprintf("%s-Addr", name)
// 			nodes[i].BlockchainInfo.Accounts[name] = &block.Account{
// 				Address: addrKey,
// 				Balance: balance,
// 			}
// 			nodes[i].BlockchainInfo.AddresstoName[addrKey] = name
// 		}
// 	}

// 	// 为每个分片准备一个测试交易
// 	testTransactions := []*block.Transaction{
// 		block.NewTransaction("Alice", "Bob", 100, "Client1", serverAddrs[0]),
// 		block.NewTransaction("Bob", "Charlie", 50, "Client2", serverAddrs[1]),
// 		block.NewTransaction("Charlie", "Dave", 75, "Client3", serverAddrs[2]),
// 	}

// 	// 确保交易ID不为空
// 	for i, tx := range testTransactions {
// 		if tx.TxID == (common.Hash{}) {
// 			tx.TxID = common.HexToHash(fmt.Sprintf("0x%d%d", i+1, i))
// 		}
// 	}

// 	// 运行测试：每个分片的主节点发送交易结果
// 	for i := 0; i < TestShardCount; i++ {
// 		shardMainNodeIdx := i * TestNodesPerShard // 每个分片的主节点索引
// 		mainNode := nodes[shardMainNodeIdx]

// 		// 发送交易结果
// 		t.Logf("分片%d主节点发送交易结果回调", i+1)
// 		mainNode.SendTransactionResult(testTransactions[i], true)
// 	}

// 	// 等待所有回调完成
// 	time.Sleep(2 * time.Second)

// 	// 验证每个分片是否都收到了相应的交易结果
// 	for i := 0; i < TestShardCount; i++ {
// 		resultMutex.Lock()
// 		result, exists := receivedResults[uint64(i)]
// 		resultMutex.Unlock()

// 		if !exists {
// 			t.Errorf("分片%d没有收到交易结果", i+1)
// 			continue
// 		}

// 		// 验证结果
// 		if result.Error != "nil" {
// 			t.Errorf("分片%d: 期望错误为nil，但得到: %s", i+1, result.Error)
// 		}

// 		if result.Result != testTransactions[i].TxID.Hex() {
// 			t.Errorf("分片%d: 期望结果为交易ID %s，但得到: %s",
// 				i+1, testTransactions[i].TxID.Hex(), result.Result)
// 		}

// 		if result.ClientID != testTransactions[i].ClientID {
// 			t.Errorf("分片%d: 期望客户端ID为 %s，但得到: %s",
// 				i+1, testTransactions[i].ClientID, result.ClientID)
// 		}
// 	}
// }

// // TestFullTransactionFlow 测试完整的交易流程
// func TestFullTransactionFlow(t *testing.T) {
// 	// 使用互斥锁保护结果变量
// 	var resultMutex sync.Mutex
// 	var receivedResult *com.ExcuteResult

// 	// 创建一个HTTP服务器模拟客户端
// 	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
// 		if r.URL.Path == "/result" {
// 			var result com.ExcuteResult
// 			err := json.NewDecoder(r.Body).Decode(&result)
// 			if err != nil {
// 				t.Errorf("解析交易结果失败: %v", err)
// 				return
// 			}

// 			// 安全地存储结果
// 			resultMutex.Lock()
// 			receivedResult = &result
// 			resultMutex.Unlock()

// 			// 返回成功
// 			w.WriteHeader(http.StatusOK)
// 			fmt.Fprintf(w, "OK")
// 		}
// 	}))
// 	defer server.Close()

// 	// 提取服务器地址，去掉"http://"前缀
// 	serverAddr := server.URL[7:]

// 	// 创建节点配置
// 	nodeConfig := map[string]string{
// 		"TestNode": serverAddr,
// 	}

// 	// 创建和初始化节点
// 	node := NewNode("TestNode", nodeConfig)

// 	// 初始化区块链状态 - 使用新的账户管理方式
// 	aliceAddr := "Alice-Addr"
// 	bobAddr := "Bob-Addr"
//
// 	// 创建Alice账户
// 	aliceAccount := &block.Account{
// 		Address: aliceAddr,
// 		Balance: 1000,
// 		Nonce:   0,
// 		Storage: make(map[string]string),
// 	}
//
// 	// 创建Bob账户
// 	bobAccount := &block.Account{
// 		Address: bobAddr,
// 		Balance: 500,
// 		Nonce:   0,
// 		Storage: make(map[string]string),
// 	}
//
// 	// 添加到世界状态
// 	node.BlockchainInfo.WorldState.SetAccount(aliceAddr, aliceAccount)
// 	node.BlockchainInfo.WorldState.SetAccount(bobAddr, bobAccount)
//
// 	// 记录名称到地址的映射
// 	node.BlockchainInfo.NameToAddress["Alice"] = aliceAddr
// 	node.BlockchainInfo.NameToAddress["Bob"] = bobAddr

// 	// 创建一个测试交易
// 	tx := block.NewTransaction("Alice", "Bob", 100, "TestClient", serverAddr)

// 	// 确保交易ID不为空
// 	if tx.TxID == (common.Hash{}) {
// 		tx.TxID = common.HexToHash("0x123456789abcdef")
// 	}

// 	// 手动触发交易回调
// 	node.SendTransactionResult(tx, true)

// 	// 等待接收结果，设置超时
// 	timeout := time.After(5 * time.Second)
// 	ticker := time.NewTicker(100 * time.Millisecond)
// 	defer ticker.Stop()

// 	for {
// 		select {
// 		case <-ticker.C:
// 			resultMutex.Lock()
// 			if receivedResult != nil {
// 				// 验证结果
// 				if receivedResult.Error != "nil" {
// 					t.Errorf("期望错误为nil，但得到: %s", receivedResult.Error)
// 				}
// 				if receivedResult.Result != tx.TxID.Hex() {
// 					t.Errorf("期望结果为交易ID %s，但得到: %s", tx.TxID.Hex(), receivedResult.Result)
// 				}
// 				if receivedResult.ClientID != tx.ClientID {
// 					t.Errorf("期望客户端ID为 %s，但得到: %s", tx.ClientID, receivedResult.ClientID)
// 				}
// 				resultMutex.Unlock()
// 				return
// 			}
// 			resultMutex.Unlock()
// 		case <-timeout:
// 			t.Error("接收交易结果超时")
// 			return
// 		}
// 	}
// }
