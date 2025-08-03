package client

import (
	"ELASTICO/Elastico/block"
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/consensus/com"
	"ELASTICO/Elastico/consensus/pbft"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"bytes"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net/http"
	"sync"
)

// 账户信息结构
type AccountInfo struct {
	Address string            `json:"address"`
	Name    string            `json:"name"`
	Balance uint64            `json:"balance"`
	Nonce   uint64            `json:"nonce"`
	Storage map[string]string `json:"storage"`
}

// 用于跟踪交易响应状态的结构
type TxResponseStatus struct {
	SuccessCount int
	FailCount    int
	Responses    map[string]com.ExcuteResult // 节点URL -> 响应
}

type Client struct {
	NodeID      string   // 客户节点的名称标识符
	NodeUrl     string   // 客户端节点的url(用来接收PBFT主节点的reply Msg)
	AllNodeURLs []string // 所有节点的URL

	successfulTx      int // 成功执行的交易数量
	successfulTxMutex sync.RWMutex

	// 添加交易响应计数和映射
	txResponses      map[string]*TxResponseStatus // 交易ID -> 响应状态
	txResponsesMutex sync.RWMutex

	// 记录已经处理过的交易，避免重复打印
	processedTxs      map[string]bool
	processedTxsMutex sync.RWMutex
}

// 消息处理回调函数，保存查询结果
type QueryCallback func(accounts map[string]*block.Account)

// 查询结果缓存
var queryResults = make(map[string]map[string]*block.Account)
var queryResultsMutex sync.RWMutex
var queryCallbacks = make(map[string]QueryCallback)
var queryCallbacksMutex sync.RWMutex

func NewClient(nodeID string, nodeUrl string, allNodeURLs []string) *Client {

	c := &Client{
		NodeID:       nodeID,
		NodeUrl:      nodeUrl,
		AllNodeURLs:  allNodeURLs,
		successfulTx: 0,
		txResponses:  make(map[string]*TxResponseStatus),
		processedTxs: make(map[string]bool),
	}

	http.HandleFunc("/result", func(w http.ResponseWriter, r *http.Request) {
		var result com.ExcuteResult
		err := json.NewDecoder(r.Body).Decode(&result)
		if err != nil {
			loglogrus.Log.Errorf("[Client] ExcuteResult Msg json解码失败,err:%v", err)
			return
		} else {
			// loglogrus.Log.Infof("[Client] 客户端收到交易结果: %v", result)
			if result.Error == "nil" {
				c.successfulTxMutex.Lock()
				c.successfulTx += 1
				c.successfulTxMutex.Unlock()
			}

			// 获取交易ID
			txID := result.Result

			// 检查是否已经处理过这个交易
			c.processedTxsMutex.RLock()
			if c.processedTxs[txID] {
				c.processedTxsMutex.RUnlock()
				return
			}
			c.processedTxsMutex.RUnlock()

			// 更新响应计数
			c.txResponsesMutex.Lock()

			// 如果这个交易ID还没有记录，创建一个新的响应状态
			if _, exists := c.txResponses[txID]; !exists {
				loglogrus.Log.Infof("[Client] 为交易 %s 创建新的响应状态", txID)
				c.txResponses[txID] = &TxResponseStatus{
					SuccessCount: 0,
					FailCount:    0,
					Responses:    make(map[string]com.ExcuteResult),
				}
			}

			// 如果这个节点之前没有响应过这个交易，更新计数
			if _, responded := c.txResponses[txID].Responses[result.NodeName]; !responded {
				if result.Error == "nil" {
					c.txResponses[txID].SuccessCount += 1
				} else {
					c.txResponses[txID].FailCount += 1
				}
			}
			// 记录这个节点的响应
			c.txResponses[txID].Responses[result.NodeName] = result

			// 获取当前成功和失败的计数
			successCount := c.txResponses[txID].SuccessCount
			failCount := c.txResponses[txID].FailCount
			// loglogrus.Log.Infof("[Client] 交易 %s 成功计数: %d, 失败计数: %d", txID, successCount, failCount)

			// 计算多数派阈值
			majorityThreshold := len(c.AllNodeURLs)/2 + 1

			// 检查是否有超过半数的相同结果
			printResult := false
			resultType := ""

			if successCount >= majorityThreshold {
				printResult = true
				resultType = "成功"

				// 处理查询交易结果
				if result.Data != nil {
					var accounts map[string]*block.Account

					// 将 result.Data 转换为 map[string]*block.Account
					if data, ok := result.Data.(map[string]interface{}); ok {
						accounts = make(map[string]*block.Account)
						for addr, accData := range data {
							if accDataMap, ok := accData.(map[string]interface{}); ok {
								balance, _ := accDataMap["Balance"].(float64)
								nonce, _ := accDataMap["Nonce"].(float64)

								storage := make(map[string]string)
								if storageData, ok := accDataMap["Storage"].(map[string]interface{}); ok {
									for k, v := range storageData {
										storage[k] = fmt.Sprintf("%v", v)
									}
								}

								accounts[addr] = &block.Account{
									Balance: uint64(balance),
									Nonce:   uint64(nonce),
									Storage: storage,
								}
							}
						}

						// 保存查询结果
						queryResultsMutex.Lock()
						queryResults[txID] = accounts
						queryResultsMutex.Unlock()

						// 调用回调函数
						queryCallbacksMutex.RLock()
						if callback, exists := queryCallbacks[txID]; exists {
							go callback(accounts)

							// 移除回调
							queryCallbacksMutex.RUnlock()
							queryCallbacksMutex.Lock()
							delete(queryCallbacks, txID)
							queryCallbacksMutex.Unlock()
						} else {
							queryCallbacksMutex.RUnlock()
						}
					}
				}
			} else if failCount >= majorityThreshold {
				printResult = true
				resultType = "失败"
			}

			if printResult {
				// 标记此交易已处理
				c.processedTxsMutex.Lock()
				c.processedTxs[txID] = true
				c.processedTxsMutex.Unlock()

				// 打印结果
				loglogrus.Log.Infof("[Client] 交易 %s 已收到超过半数节点返回相同结果(%s)，成功节点数: %d，失败节点数: %d\n",
					txID, resultType, successCount, failCount)
				result.NodeName = "ALL NODES"
				resultStr, _ := json.MarshalIndent(result, "", "")
				loglogrus.Log.Infof("[Client] 执行结果: %s\n", string(resultStr))

				// 清理这个交易的记录
				delete(c.txResponses, txID)
			}

			c.txResponsesMutex.Unlock()
		}
	})

	// 启动HTTP服务器并监听端口
	go http.ListenAndServe(nodeUrl, nil)

	return c
}

func (c *Client) BakcSuccessfulTxCount() int {
	c.successfulTxMutex.RLock()
	defer c.successfulTxMutex.RUnlock()

	return c.successfulTx
}

// 发送交易请求
func (c *Client) SendTransaction(from string, to string, value uint64) {
	tx := block.NewTransaction(from, to, value, c.NodeID, c.NodeUrl)

	request := &pbft.RequestMsg{
		Tx:     tx,
		TxHash: common.Hash{},
	}

	// 计算交易哈希
	request.Hash()

	encodeByte, err := json.Marshal(request)
	if err != nil {
		loglogrus.Log.Errorf("[Client] RequestMsg json编码失败,err:%v", err)
		return
	}

	// 广播到所有节点
	for _, nodeURL := range c.AllNodeURLs {
		go send(nodeURL+"/req", encodeByte)
	}

	loglogrus.Log.Infof("[Client] 客户端广播交易请求: From:%s To:%s Value:%d TxID:%s\n",
		tx.From, tx.To, tx.Value, tx.TxID.Hex())
}

// SendQueryTransaction 发送查询世界状态的交易请求
func (c *Client) SendQueryTransaction(from string, callback QueryCallback) string {
	tx := block.NewQueryTransaction(from, c.NodeID, c.NodeUrl)

	request := &pbft.RequestMsg{
		Tx:     tx,
		TxHash: common.Hash{},
	}

	// 计算交易哈希
	request.Hash()

	// 如果提供了回调函数，注册它
	if callback != nil {
		txIDString := tx.TxID.Hex()
		queryCallbacksMutex.Lock()
		queryCallbacks[txIDString] = callback
		queryCallbacksMutex.Unlock()
	}

	encodeByte, err := json.Marshal(request)
	if err != nil {
		loglogrus.Log.Errorf("[Client] QueryRequestMsg json编码失败,err:%v", err)
		return ""
	}

	// 广播到所有节点
	for _, nodeURL := range c.AllNodeURLs {
		go send(nodeURL+"/req", encodeByte)
	}

	loglogrus.Log.Infof("[Client] 客户端广播查询交易请求: From:%s TxID:%s\n", tx.From, tx.TxID.Hex())

	return tx.TxID.Hex()
}

// 获取查询结果
func (c *Client) GetQueryResult(txID string) map[string]*block.Account {
	queryResultsMutex.RLock()
	defer queryResultsMutex.RUnlock()

	return queryResults[txID]
}

func send(url string, msg []byte) {
	buff := bytes.NewBuffer(msg)
	http.Post("http://"+url, "application/json", buff)
}

// 查询世界状态 (原始HTTP GET方式，不经过共识)
func (c *Client) QueryWorldState() ([]AccountInfo, error) {
	// 选择第一个节点查询世界状态
	if len(c.AllNodeURLs) == 0 {
		return nil, fmt.Errorf("没有可用的节点")
	}

	nodeURL := c.AllNodeURLs[0]
	url := fmt.Sprintf("http://%s/worldstate", nodeURL)

	// 发送GET请求
	resp, err := http.Get(url)
	if err != nil {
		loglogrus.Log.Errorf("[Client] 查询世界状态失败: %v", err)
		return nil, err
	}
	defer resp.Body.Close()

	// 读取响应
	body, err := ioutil.ReadAll(resp.Body)
	if err != nil {
		loglogrus.Log.Errorf("[Client] 读取世界状态响应失败: %v", err)
		return nil, err
	}

	// 解析响应
	var accounts []AccountInfo
	err = json.Unmarshal(body, &accounts)
	if err != nil {
		loglogrus.Log.Errorf("[Client] 解析世界状态响应失败: %v", err)
		return nil, err
	}

	return accounts, nil
}
