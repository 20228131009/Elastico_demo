package main

import (
	"ELASTICO/Elastico/block"
	"ELASTICO/Elastico/client"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"ELASTICO/Elastico/network"
	"fmt"
	"time"
)

// 全局配置
const (
	ShardCount      = 2 // 分片数量
	NodesPerShard   = 4 // 每个分片的节点数
	TotalNodesCount = 8 // 总节点数
)

func main() {
	// 初始化日志
	loglogrus.Log.Info("初始化日志")

	fmt.Println("启动Elastico分片共识交易回调演示...")

	// 创建基础端口配置
	baseNodePort := 9000           // 节点端口从9000开始
	clientAddr := "localhost:8000" // 客户端端口

	// 创建节点配置表
	nodeConfigs := make(map[string]string)
	for i := 0; i < TotalNodesCount; i++ {
		nodeName := fmt.Sprintf("Node%d", i+1)
		nodeAddr := fmt.Sprintf("localhost:%d", baseNodePort+i)
		nodeConfigs[nodeName] = nodeAddr
	}

	// 启动网络节点
	fmt.Println("启动Elastico节点网络...")

	// 创建节点并启动HTTP服务
	nodes := make([]*network.ConsensusNode, TotalNodesCount)
	for i := 0; i < TotalNodesCount; i++ {
		nodeName := fmt.Sprintf("Node%d", i+1)
		nodeAddr := fmt.Sprintf("localhost:%d", baseNodePort+i)

		// 如果是第一个节点，设置为主节点；其他节点连接到第一个节点
		mainNodeName := "Node1"
		if i == 0 {
			mainNodeName = nodeName
		}

		// 创建并启动节点
		fmt.Printf("启动节点: %s (连接到: %s)\n", nodeName, mainNodeName)
		nodes[i] = network.NewServer(nodeName, nodeAddr, nodeConfigs)

		// 初始化账户，所有节点都有相同的初始账户
		accounts := map[string]uint64{
			"Alice":   1000,
			"Bob":     500,
			"Charlie": 800,
			"Dave":    600,
		}

		// 使用新的账户管理方式
		for accName, balance := range accounts {
			addrKey := fmt.Sprintf("%s", accName)
			// 创建账户并添加到世界状态
			account := &block.Account{
				Address: addrKey,
				Balance: balance,
				Nonce:   0,
				Storage: make(map[string]string),
			}
			// 添加到世界状态
			nodes[i].Node.BlockchainInfo.WorldState.SetAccount(addrKey, account)
			// 记录名称到地址的映射
			nodes[i].Node.BlockchainInfo.NameToAddress[accName] = addrKey
		}

		// 启动节点HTTP服务，让节点自动通过PoW分片
		go nodes[i].HttpInitialize()
	}
	time.Sleep(10 * time.Second)

	// 等待节点初始化和PoW分片完成
	fmt.Println("等待节点初始化和PoW分片完成...")
	time.Sleep(5 * time.Second)

	// 创建一个客户端，连接到所有节点
	fmt.Println("启动客户端...")
	// 将nodeConfigs转换为节点地址列表
	nodeAddrs := make([]string, 0, len(nodeConfigs))
	for _, addr := range nodeConfigs {
		nodeAddrs = append(nodeAddrs, addr)
	}
	client := client.NewClient("Client1", clientAddr, nodeAddrs)

	// 等待客户端服务启动
	time.Sleep(2 * time.Second)

	// 发送测试交易
	fmt.Println("\n开始发送测试交易...")

	// 客户端向所有节点广播交易
	fmt.Println("发送交易: Alice -> Bob 100 金额")
	client.SendTransaction("Alice", "Bob", 100)

	fmt.Println("发送交易: Bob -> Charlie 50 金额")
	client.SendTransaction("Bob", "Charlie", 50)

	fmt.Println("发送交易: Charlie -> Dave 75 金额")
	client.SendTransaction("Charlie", "Dave", 75)

	fmt.Println("\n交易已发送，正在等待Elastico分片网络处理交易...")
	fmt.Println("节点处理交易后会自动回调客户端")
	fmt.Println("按Ctrl+C退出")
	for {
		time.Sleep(1 * time.Second)
	}
	// // 等待中断信号
	// sigCh := make(chan os.Signal, 1)
	// signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	// <-sigCh

	// fmt.Println("程序退出")
}
