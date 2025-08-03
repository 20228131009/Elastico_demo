package main

import (
	"ELASTICO/Elastico/block"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"ELASTICO/Elastico/network"
	"fmt"
	"os"
	"os/signal"
	"syscall"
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

	fmt.Println("启动Elastico分片共识网络...")

	// 创建基础端口配置
	baseNodePort := 9000 // 节点端口从9000开始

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

	// 等待节点初始化和PoW分片完成
	fmt.Println("等待节点初始化和PoW分片完成...")
	time.Sleep(15 * time.Second)

	fmt.Println("节点网络已启动并完成分片，等待客户端连接...")
	fmt.Println("按Ctrl+C退出")

	// 等待中断信号
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	fmt.Println("正在关闭节点网络...")
}
