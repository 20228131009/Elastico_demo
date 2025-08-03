package network

import (
	"encoding/json"
	"net/http"
	"time"

	"ELASTICO/Elastico/consensus/com"
	"ELASTICO/Elastico/consensus/final"
	"ELASTICO/Elastico/consensus/pbft"
	"ELASTICO/Elastico/consensus/pow"
	loglogrus "ELASTICO/Elastico/log_logrus"

	"github.com/gin-gonic/gin"
)

// 共识节点类
type ConsensusNode struct {
	Url  string
	Node *Node
}

// 创建一个共识节点(包含Node对象和Server对象)
func NewServer(nodeName string, nodeAddr string, pbft_cluser map[string]string) *ConsensusNode {
	node := NewNode(nodeName, pbft_cluser)          //创建Node对象
	consensusNode := &ConsensusNode{nodeAddr, node} //创建Server对象

	return consensusNode
}

func (cn *ConsensusNode) InitRouter() *gin.Engine {
	r := gin.New()
	r.Use(gin.Logger())
	r.Use(gin.Recovery())
	gin.SetMode("release")

	consensus := r.Group("")

	consensus.POST("/nodeInfo", GetNodeInfo(cn))             // 接收其他节点的标识符(NodeID)
	consensus.POST("/req", GetReq(cn))                       // 接收客户端的req
	consensus.POST("/preprepare", GetPrePrepare(cn))         // 接收pre-prepare消息
	consensus.POST("/prepare", GetPrepare(cn))               // 接收prepare消息
	consensus.POST("/commit", GetCommit(cn))                 // 接收commit消息
	consensus.POST("/reply", GetReply(cn))                   // 接收reply消息
	consensus.POST("/pow", GetPow(cn))                       // 接收pow结果
	consensus.POST("/powReply", GetPowReply(cn))             // 接收pow回复
	consensus.POST("/commissionMenu", GetCommissionMenu(cn)) // 接收委员会目录
	consensus.POST("/finalBlock", GetFinalBlock(cn))         // 接收最终区块
	consensus.POST("/pbftBlock", GetPbftBlock(cn))           // 接收pbftBlock消息
	consensus.GET("/worldstate", GetWorldState(cn))          // 查询世界状态

	return r
}

func (cn *ConsensusNode) HttpInitialize() {
	router := cn.InitRouter() //返回一个gin路由器

	s := &http.Server{
		Addr:           cn.Url,
		Handler:        router,
		ReadTimeout:    5 * time.Second,
		WriteTimeout:   5 * time.Second,
		MaxHeaderBytes: 1 << 20,
	}

	go func() { // 指定时间间隔后向其他节点广播自己的NodeID等信息
		time.Sleep(time.Second)
		// 向其他节点发送自己的的NodeID
		nodeInfoMsg := com.NodeInfo{
			NodeID:   cn.Node.NodeID,
			NodeName: cn.Node.NodeName,
			NodeUrl:  cn.Url,
		}

		cn.Node.Broadcast(nodeInfoMsg, "/nodeInfo")
	}()
	go s.ListenAndServe()
	// 启动共识节点的Server对象,监听server.url,获取其他共识节点的消息并提供服务
	loglogrus.Log.Infof("ConsensusNode(%s) will be started at %s...\n", cn.Node.NodeName, cn.Url)
	time.Sleep(10 * time.Second)
	loglogrus.Log.Infof("开挖")
	cn.Node.PowMachine.StartMining()
}

func GetNodeInfo(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg com.NodeInfo
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("NodeInfo Msg json解码失败,err:%v", err)
			return
		}

		cn.Node.NodeInfoTableMutex.Lock()
		cn.Node.NodeInfoTable[msg.NodeID] = msg
		cn.Node.NodeInfoTableMutex.Unlock()
	}
}

// 主节点接收client的request消息,进行json解码,解码后的消息输入到node.MsgEntrance管道
func GetReq(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg pbft.RequestMsg
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("Request Msg json解码失败,err:%v", err)
			return
		}
		loglogrus.Log.Infof("当前节点(%s)获取的Request Msg: From: %s, To: %s, Value: %d\n",
			cn.Node.NodeName, msg.Tx.From, msg.Tx.To, msg.Tx.Value)
		cn.Node.MsgEntrance <- &msg
	}
}

// 副本节点接收主节点的Pre-Prepare消息,进行json解码,解码后的消息输入到node.MsgEntrance管道
func GetPrePrepare(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg pbft.PrePrepareMsg
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("Pre-Prepare Msg json解码失败,err:%v", err)
			return
		}
		loglogrus.Log.Infof("当前节点(%s)获取的Pre-prepare Msg: BlockID: (%x), TxCount:(%d)\n",
			cn.Node.NodeName, msg.Block.BlockID, len(msg.Block.Transactions))

		cn.Node.MsgEntrance <- &msg
	}
}

// 接收其他节点的Prepare消息,进行json解码,解码后的消息输入到node.MsgEntrance管道
func GetPrepare(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg pbft.VoteMsg
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("Prepare Msg json解码失败,err:%v", err)
			return
		}
		loglogrus.Log.Infof("当前节点(%s)获取的Prepare Msg: NodeName:(%s), NodeID:(%x), BlockID:(%x)\n",
			cn.Node.NodeName, msg.NodeName, msg.NodeID, msg.Block.BlockID)

		cn.Node.MsgEntrance <- &msg
	}
}

// 接收其他节点的commit消息,进行json解码,解码后的消息输入到node.MsgEntrance管道
func GetCommit(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg pbft.VoteMsg
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("Commit Msg json解码失败,err:%v", err)
			return
		}
		loglogrus.Log.Infof("当前节点(%s)获取的Commit Msg: NodeName:(%s), NodeID:(%x), BlockID:(%x)\n",
			cn.Node.NodeName, msg.NodeName, msg.NodeID, msg.Block.BlockID)
		cn.Node.MsgEntrance <- &msg
	}
}

// 主节点接收其他共识节点的reply消息,进行json解码,解码后的消息输入到node.MsgEntrance管道
func GetReply(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg pbft.FinPBFTMsg
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("Reply Msg json解码失败,err:%v", err)
			return
		}
		loglogrus.Log.Infof("当前节点(%s)获取的Reply Msg: NodeID:(%x), BlockID:(%x)\n",
			cn.Node.NodeName, msg.NodeID, msg.BlockID)
		cn.Node.MsgEntrance <- &msg
	}
}

// 接收POW结果
func GetPow(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg pow.MiningResultMsg
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("POW Msg json解码失败,err:%v", err)
			return
		}
		loglogrus.Log.Infof("当前节点(%s)获取的POW Msg: NodeID:(%x), Nonce:(%d)\n",
			cn.Node.NodeName, msg.NodeID, msg.Nonce)
		cn.Node.MsgEntrance <- &msg
	}
}

// 接收POW回复
func GetPowReply(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg pow.MiningResultMsgReply
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("POW Reply Msg json解码失败,err:%v", err)
			return
		}
		loglogrus.Log.Infof("当前节点(%s)获取的POW Reply Msg: CommissionID:(%d), Passed:(%v)\n",
			cn.Node.NodeName, msg.CommissionID, msg.Passed)
		cn.Node.MsgEntrance <- &msg
	}
}

// 接收委员会目录
func GetCommissionMenu(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg pow.CommissionMenuMsg
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("Commission Menu Msg json解码失败,err:%v", err)
			return
		}
		loglogrus.Log.Infof("当前节点(%s)获取的Commission Menu Msg: InitCommissionID:(%d)\n",
			cn.Node.NodeName, msg.InitCommissionID)
		cn.Node.MsgEntrance <- &msg
	}
}

// 接收最终区块
func GetFinalBlock(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg final.FinalBlockMsg
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("Final Block Msg json解码失败,err:%v", err)
			return
		}
		loglogrus.Log.Infof("当前节点(%s)获取的Final Block Msg: NodeName:(%s), NodeID:(%x), BlockID:(%x)\n",
			cn.Node.NodeName, msg.NodeName, msg.NodeID, msg.Block.BlockID)
		cn.Node.MsgEntrance <- &msg
	}
}

// 接收最终委员会消息
func GetPbftBlock(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		var msg pbft.PBFTBlock
		err := json.NewDecoder(c.Request.Body).Decode(&msg)
		if err != nil {
			loglogrus.Log.Errorf("Pbft Block Msg json解码失败,err:%v", err)
			return
		}
		loglogrus.Log.Infof("当前节点(%s)获取的Pbft Block Msg: CommissionID:(%d), BlockID:(%x)\n",
			cn.Node.NodeName, msg.CommissionID, msg.Block.BlockID)
		cn.Node.MsgEntrance <- &msg
	}
}

// 查询世界状态
func GetWorldState(cn *ConsensusNode) func(*gin.Context) {
	return func(c *gin.Context) {
		// 获取节点的世界状态
		accounts := cn.Node.BlockchainInfo.WorldState.GetAllAccounts()

		// 构建响应数据
		type AccountInfo struct {
			Address string            `json:"address"`
			Name    string            `json:"name"`
			Balance uint64            `json:"balance"`
			Nonce   uint64            `json:"nonce"`
			Storage map[string]string `json:"storage"`
		}

		response := make([]AccountInfo, 0, len(accounts))
		for addr, account := range accounts {
			name := cn.Node.BlockchainInfo.GetAccountName(addr)
			accountInfo := AccountInfo{
				Address: addr,
				Name:    name,
				Balance: account.Balance,
				Nonce:   account.Nonce,
				Storage: account.Storage,
			}
			response = append(response, accountInfo)
		}

		c.JSON(http.StatusOK, response)
	}
}
