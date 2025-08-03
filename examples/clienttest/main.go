package main

import (
	"ELASTICO/Elastico/block"
	"ELASTICO/Elastico/client"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// 全局配置
const (
	TotalNodesCount = 8 // 总节点数
)

func main() {
	// 初始化日志
	loglogrus.Log.Info("初始化客户端日志")

	fmt.Println("启动Elastico客户端...")

	// 创建基础端口配置
	baseNodePort := 9000           // 节点端口从9000开始
	clientAddr := "localhost:8000" // 客户端端口

	// 创建节点地址列表
	nodeAddrs := make([]string, TotalNodesCount)
	for i := 0; i < TotalNodesCount; i++ {
		nodeAddrs[i] = fmt.Sprintf("localhost:%d", baseNodePort+i)
	}

	// 创建一个客户端，连接到所有节点
	fmt.Println("连接到Elastico节点网络...")
	client := client.NewClient("Client1", clientAddr, nodeAddrs)

	// 显示可用账户
	fmt.Println("\n可用账户:")
	fmt.Println("- Alice (初始余额: 1000)")
	fmt.Println("- Bob (初始余额: 500)")
	fmt.Println("- Charlie (初始余额: 800)")
	fmt.Println("- Dave (初始余额: 600)")

	// 显示命令帮助
	printHelp()

	// 读取用户输入
	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("\n> ")
		if !scanner.Scan() {
			break
		}

		input := scanner.Text()
		parts := strings.Fields(input)
		if len(parts) == 0 {
			continue
		}

		command := parts[0]
		switch command {
		case "send":
			if len(parts) != 4 {
				fmt.Println("错误: 参数不足。使用格式: send <发送方> <接收方> <金额>")
				continue
			}
			from := parts[1]
			to := parts[2]
			amount, err := strconv.ParseUint(parts[3], 10, 64)
			if err != nil {
				fmt.Println("错误: 金额必须是正整数")
				continue
			}

			fmt.Printf("发送交易: %s -> %s %d 金额\n", from, to, amount)
			client.SendTransaction(from, to, amount)

		case "state":
			fmt.Println("查询世界状态...")
			accounts, err := client.QueryWorldState()
			if err != nil {
				fmt.Printf("查询世界状态失败: %v\n", err)
				continue
			}

			fmt.Println("\n=========================================")
			fmt.Println("            世界状态账户信息             ")
			fmt.Println("=========================================")

			if len(accounts) == 0 {
				fmt.Println("当前世界状态中没有账户")
			} else {
				for i, account := range accounts {
					fmt.Printf("[%d] 账户: %s", i+1, account.Name)
					if account.Name == "" {
						fmt.Printf(" (地址: %s)", account.Address)
					}
					fmt.Println()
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
			}
			fmt.Println("=========================================")

		case "query":
			// 查询交易（经过共识）
			if len(parts) > 2 {
				fmt.Println("错误: 参数过多。使用格式: query 或 query <账户名>")
				continue
			}

			// 同步等待查询结果
			var wg sync.WaitGroup
			wg.Add(1)

			var from string
			if len(parts) == 2 {
				from = parts[1] // 查询指定账户
				fmt.Printf("通过共识查询账户 %s 的信息...\n", from)
			} else {
				from = "" // 查询所有账户
				fmt.Println("通过共识查询所有账户信息...")
			}

			// 发送查询交易并注册回调函数
			txID := client.SendQueryTransaction(from, func(accounts map[string]*block.Account) {
				fmt.Println("\n=========================================")
				fmt.Println("         共识查询结果(世界状态)          ")
				fmt.Println("=========================================")

				if len(accounts) == 0 {
					fmt.Println("查询结果中没有账户信息")
				} else {
					i := 1
					for addr, account := range accounts {
						// 尝试获取账户名称
						name := ""
						if addr == "Alice" || addr == "Bob" || addr == "Charlie" || addr == "Dave" {
							name = addr
						}

						fmt.Printf("[%d] 账户: %s", i, name)
						if name == "" {
							fmt.Printf(" (地址: %s)", addr)
						}
						fmt.Println()
						fmt.Printf("    余额: %d\n", account.Balance)
						fmt.Printf("    Nonce: %d\n", account.Nonce)
						if len(account.Storage) > 0 {
							fmt.Println("    存储数据:")
							for key, value := range account.Storage {
								fmt.Printf("      %s: %s\n", key, value)
							}
						}
						fmt.Println("-----------------------------------------")
						i++
					}
				}
				fmt.Println("=========================================")
				wg.Done()
			})

			fmt.Printf("共识查询交易已发送，交易ID: %s\n", txID)
			fmt.Println("等待查询结果...")

			// 等待最多10秒钟，防止永久阻塞
			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()

			select {
			case <-done:
				// 查询完成
			case <-time.After(10 * time.Second):
				fmt.Println("查询超时，请稍后再试或检查网络连接")
			}

		case "help":
			printHelp()

		case "exit", "quit":
			fmt.Println("退出客户端...")
			return

		default:
			fmt.Println("未知命令。输入 'help' 查看可用命令。")
		}
	}
}

func printHelp() {
	fmt.Println("\n可用命令:")
	fmt.Println("  send <发送方> <接收方> <金额>  - 发送交易")
	fmt.Println("  state                       - 查询世界状态(HTTP直接查询)")
	fmt.Println("  query [账户名]               - 通过共识查询世界状态，可选指定单一账户")
	fmt.Println("  help                        - 显示帮助信息")
	fmt.Println("  exit/quit                   - 退出客户端")
	fmt.Println("\n示例:")
	fmt.Println("  send Alice Bob 100")
	fmt.Println("  query")
	fmt.Println("  query Alice")
}
