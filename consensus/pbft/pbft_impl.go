package pbft

import (
	"ELASTICO/Elastico/block"
	"ELASTICO/Elastico/common"
	"ELASTICO/Elastico/consensus/com"
	common2 "ELASTICO/Elastico/consensus/com"
	loglogrus "ELASTICO/Elastico/log_logrus"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"reflect"
)

type State struct {
	NodeName        string
	NodeID          common.NodeID
	CommissionNodes []common2.NodeInfo

	CommissionID uint64   //当前委员会id
	MsgLogs      *MsgLogs //记录本轮共识产生的log消息
	CurrentStage Stage    //当前共识阶段

	Block *block.Block

	// WorldState      database.Database // 存储世界状态的数据库
	// WorldStateMutex sync.RWMutex
}

type MsgLogs struct {
	ReqMsg      []*RequestMsg
	PrepareMsgs map[common.NodeID]VoteMsg
	CommitMsgs  map[common.NodeID]VoteMsg
}

type Stage int

const (
	Idle        Stage = iota // Node is created successfully, but the consensus process is not started yet.
	PrePrepared              // The ReqMsgs is processed successfully. The node is ready to head to the Prepare stage.
	Prepared                 // Same with `prepared` stage explained in the original paper.
	Committed                // Same with `committed-local` stage explained in the original paper.
	Final                    // 最终共识状态
)

// f: # of Byzantine faulty node
// f = (n­1) / 3
// n = 4, in this case.
const f = 1

// 根据 视图id 为本轮共识创建新的共识状态对象State
func CreateState(commissionID uint64, nodeName string, nodeID common.NodeID, commissionNodes []common2.NodeInfo) *State {
	state := &State{
		NodeName:        nodeName,
		NodeID:          nodeID,
		CommissionNodes: commissionNodes,
		CommissionID:    commissionID,
		MsgLogs: &MsgLogs{
			ReqMsg:      nil,
			PrepareMsgs: make(map[common.NodeID]VoteMsg),
			CommitMsgs:  make(map[common.NodeID]VoteMsg),
		},
		CurrentStage: Idle,
	}

	return state

}

// 根据传入的RequestMsg消息,更新本轮共识的State对象,同时返回pre-prepare阶段需要使用的PrePrepareMsg消息
func (state *State) StartConsensus(prevHash common.Hash, height uint64, senderID common.NodeID, senderName string, txSet []block.Transaction, prv *ecdsa.PrivateKey) *PrePrepareMsg {

	// Change the stage to pre-prepared.
	state.CurrentStage = PrePrepared //更新state对象的共识阶段为Pre-Prepared

	newBlock := block.NewPBFTBlock(prevHash, txSet, height)

	state.Block = newBlock

	return &PrePrepareMsg{
		CommissionID: state.CommissionID,
		// SequenceID: sequenceID,
		NodeName: senderName,
		NodeID:   senderID,
		Block:    newBlock,
	}
}

// 副本节点接收主节点发送的pre-prepare消息,验证消息正确性,更新共识状态,生成prepareMsg
func (state *State) PrePrepare(prePrepareMsg *PrePrepareMsg, nodeID common.NodeID, nodeName string) (*VoteMsg, error) {
	// 1.Verify if v, n(a.k.a. sequenceID), d are correct.
	if !state.verifyMsg(prePrepareMsg.CommissionID) { //验证此pre-prepare消息的正确性(sequenceID是否正确)
		loglogrus.Log.Warnf("[PBFT] pre-prepareCommissionID 异常\n")
		return nil, errors.New("pre-prepare message is corrupted")
	}

	// 2.验证区块(数字签名和哈希值)
	rblock := prePrepareMsg.Block

	loglogrus.Log.Infof("当前节点(%s)收到的 pre-prepare Msg 中区块包含的数字签名个数为:%d\n", nodeName, len(rblock.Votes))

	sigValids := make([]bool, len(rblock.Votes))
	for i := 0; i < len(sigValids); i++ {
		sigValids[i] = false
	}
	// 3.所有签名都需要进行验证
	for index, sig := range rblock.Votes {
		for _, nodeInfo := range state.CommissionNodes {
			if com.ValidateSignature(rblock.BlockID, nodeInfo.NodeID, sig) {
				sigValids[index] = true
				break
			}
		}
	}

	// 4.仅有通过验证的数字签名才会被保留
	validSigs := make([]block.Signature, 0)
	for index, sigValid := range sigValids {
		if sigValid {
			validSigs = append(validSigs, rblock.Votes[index])
		}
	}
	rblock.Votes = validSigs

	// 5.Change the stage to pre-prepared.
	state.CurrentStage = PrePrepared //改变共识状态
	state.Block = rblock

	return &VoteMsg{
		MsgType:      PrepareMsg,
		CommissionID: state.CommissionID,
		// SequenceID: prePrepareMsg.SequenceID,
		NodeID: nodeID,
		Block:  rblock,
	}, nil
}

// 1.验证收到的prepare消息是否正确
// 2.将获取的prepareMsg添加到日志消息池MsgLogs(key为来源NodeID)
// 3.判断收集的prepareMsg是否足够,能否进入下一commit共识阶段
// 4.如果可以，组建commit消息
func (state *State) Prepare(prepareMsg *VoteMsg, prv *ecdsa.PrivateKey, nodeID common.NodeID, nodeName string) (*VoteMsg, error) {
	// 1.验证prepare消息是否正确
	if !state.verifyMsg(prepareMsg.CommissionID) {
		return nil, errors.New("prepare message is corrupted")
	}
	// 2.验证区块(数字签名和哈希值)
	rblock := prepareMsg.Block

	// loglogrus.Log.Infof("当前节点(%s)收到来自节点(%s)(%x)的 prepare Msg 中区块包含的数字签名个数为:%d\n", nodeName, prepareMsg.NodeName, prepareMsg.NodeID, len(rblock.Votes))

	sigValids := make([]bool, len(rblock.Votes))
	for i := 0; i < len(sigValids); i++ {
		sigValids[i] = false
	}
	// 3.所有签名都需要进行验证
	for index, sig := range rblock.Votes {
		for _, nodeInfo := range state.CommissionNodes {
			if com.ValidateSignature(rblock.BlockID, nodeInfo.NodeID, sig) {
				sigValids[index] = true
				break
			}
		}
	}
	// 4.仅有通过验证的数字签名才会被保留
	validSigs := make([]block.Signature, 0)
	for index, sigValid := range sigValids {
		if sigValid {
			validSigs = append(validSigs, rblock.Votes[index])
		}
	}
	rblock.Votes = validSigs
	prepareMsg.Block = rblock

	// for index, sig := range rblock.Votes {
	// 	loglogrus.Log.Infof("当前节点(%s)通过验证的数字签名总共有(%d)条,当前为第%d条: %v\n", nodeName, len(rblock.Votes), index, sig)
	// }

	// Append msg to its logs
	state.MsgLogs.PrepareMsgs[prepareMsg.NodeID] = *prepareMsg //将获取的prepareMsg添加到日志消息池MsgLogs(key为来源NodeID)

	// Print current voting status
	loglogrus.Log.Debugf("当前节点(%s)已搜集的Prepare消息Vote Num:%d", nodeName, len(state.MsgLogs.PrepareMsgs))

	validSigSet := make([]block.Signature, 0)

	if state.prepared(nodeName, rblock.BlockID, &validSigSet) { //需要判断是否可以进入下一commit共识阶段,如果可以返回组建的commit消息
		// Change the stage to prepared.
		state.CurrentStage = Prepared //更新共识阶段为prepared(已经完成prepare阶段共识)

		rblock.Votes = make([]block.Signature, 0)
		rblock.Votes = append(rblock.Votes, validSigSet...)

		return &VoteMsg{
			MsgType:      CommitMsg,
			CommissionID: state.CommissionID,
			// SequenceID: prepareMsg.SequenceID,

			NodeID: nodeID,
			Block:  rblock,
		}, nil
	}

	return nil, nil
}

// 1.验证收到的commit消息是否正确
// 2.将获取的commitMsg添加到日志消息池MsgLogs(key为来源NodeID)
// 3.判断收集的commitMsg是否足够,能否进入下一reply共识阶段
// 4.如果可以，组建FinPBFTMsg消息
func (state *State) Commit(commitMsg *VoteMsg, prv *ecdsa.PrivateKey, nodeID common.NodeID, nodeName string) (*FinPBFTMsg, error) {
	// 1.验证commit消息是否正确
	if !state.verifyMsg(commitMsg.CommissionID) {
		return nil, errors.New("commit message is corrupted")
	}
	// 2.验证区块(数字签名和哈希值)
	rblock := commitMsg.Block
	sigValids := make([]bool, len(rblock.Votes))
	for i := 0; i < len(sigValids); i++ {
		sigValids[i] = false
	}
	// 3.所有签名都需要进行验证
	for index, sig := range rblock.Votes {
		for _, nodeInfo := range state.CommissionNodes {
			if com.ValidateSignature(rblock.BlockID, nodeInfo.NodeID, sig) {
				sigValids[index] = true
				break
			}
		}
	}
	// 4.仅有通过验证的数字签名才会被保留
	validSigs := make([]block.Signature, 0)
	for index, sigValid := range sigValids {
		if sigValid {
			validSigs = append(validSigs, rblock.Votes[index])
		}
	}
	rblock.Votes = validSigs
	commitMsg.Block = rblock

	// if len(rblock.Votes) < 2*f {
	// 	return nil, errors.New("commit Msg 没有包含足够数量的数字签名")
	// }

	// Append msg to its logs
	state.MsgLogs.CommitMsgs[commitMsg.NodeID] = *commitMsg //将获取的commitMsg添加到日志消息池MsgLogs(key为来源NodeID)

	// Print current voting status
	//loglogrus.Log.Debugf("当前节点已搜集的Commit消息Vote Num:%d", len(state.MsgLogs.CommitMsgs))

	validSigSet := make([]block.Signature, 0)
	if state.committed(nodeName, rblock.BlockID, &validSigSet) { //需要判断是否可以进入下一reply共识阶段,如果可以返回组建的reply消息

		// Change the stage to prepared.
		state.CurrentStage = Committed //更新共识阶段为committed(已经完成commit阶段共识)
		// state.LastSequenceID = commitMsg.SequenceID //更新State的sequenceID

		finPBFTMsg := &FinPBFTMsg{
			CommissionID: state.CommissionID,
			NodeName:     nodeName,
			NodeID:       nodeID,
			BlockID:      rblock.BlockID,
		}

		finPBFTMsg.DigitalSignature(prv)

		return finPBFTMsg, nil
	}

	return nil, nil
}

// 主节点验证来自各个副本节点的reply消息正确
func (state *State) Reply(fpMsg *FinPBFTMsg) (PBFTBlock, error) {

	if !com.ValidateSignature(fpMsg.Hashs, fpMsg.NodeID, fpMsg.Signature) || state.Block.BlockID != fpMsg.BlockID {
		loglogrus.Log.Warnf("[PBFT] reply Msg 中包含的交易无法通过数字签名验证\n")
		return PBFTBlock{}, errors.New("reply message is invalid")
	} else {
		return PBFTBlock{
			CommissionID: state.CommissionID,
			NodeName:     fpMsg.NodeName,
			NodeID:       fpMsg.NodeID,
			Block:        state.Block,
		}, nil
	}

}

// 传入的参数分别为待检测消息包含的 viewID,sequenceID,数字摘要(检查sequenceID是否正确,request消息的摘要是否正确)
func (state *State) verifyMsg(commissionID uint64) bool {
	// Wrong view. That is, wrong configurations of peers to start the consensus.
	if state.CommissionID != commissionID {
		loglogrus.Log.Warnf("当前节点(%s)的委员会ID(%d)与收到的pre-prepare消息的委员会ID(%d)不一致\n", state.NodeName, state.CommissionID, commissionID)
		return false
	}

	return true
}

// 判断当前节点是否已经完成了prepare共识阶段,可以进入下一commit阶段
// 1.检查State对象是否有作为共识目标的request消息(MsgLogs.ReqMsg是否有)
// 2.检查当前节点是否已经收集到了足够的 prepareMsg (至少需要收集到2f条其他节点的prepare消息)
// func (state *State) prepared(nodeName string, blockID common.Hash, nodeIDMap map[common.NodeID]struct{}, validSigs *[]block.Signature)
func (state *State) prepared(nodeName string, blockID common.Hash, validSigs *[]block.Signature) bool {
	// if state.MsgLogs.ReqMsg == nil {
	// 	return false
	// }

	if len(state.MsgLogs.PrepareMsgs) < 2*f {
		loglogrus.Log.Infof("[pbft] 当前节点(%s)没有收集到足够数量(当前数量:%d  目标数量:%d)的 Prepare Msg\n", nodeName, len(state.MsgLogs.PrepareMsgs), 2*f)
		return false
	}

	loglogrus.Log.Infof("当前节点(%s)收集到足够数量的 Prepare Msg,数量为:%d\n", nodeName, len(state.MsgLogs.PrepareMsgs))

	// 1.确保这 2*f条消息中包含的区块哈希值是一样的(这样才是同一个区块)
	blockHash := common.Hash{}
	sameBlockCount := 0

	sigSet := make([]block.Signature, 0) // 获取所有的数字签名(会存在重复)

	for _, vMsg := range state.MsgLogs.PrepareMsgs {

		//loglogrus.Log.Infof("当前节点(%s)收到来自节点(%s)(%x)的区块,包含数字签名:%v\n", nodeName, vMsg.NodeName, vMsg.NodeID, vMsg.Block.Votes)

		sigSet = append(sigSet, vMsg.Block.Votes...)

		if reflect.DeepEqual(blockHash, common.Hash{}) {
			blockHash = vMsg.Block.CalculateHash() // 重新在本地计算一次区块的哈希值
		}
		if reflect.DeepEqual(blockHash, vMsg.Block.BlockID) { // 发现同一个区块,sameBlockCount++
			sameBlockCount++
		}
	}
	if sameBlockCount < 2*f {
		loglogrus.Log.Infof("[pbft] 当前节点(%s) 搜集的 prepare Msg 集合中包含的区块不一致 \n", nodeName)
		return false
	}
	return true

	// loglogrus.Log.Infof("[PBFT] 当前节点(%s) 搜集的 数字签名总数:%d\n", nodeName, len(sigSet))
	// for index, sig := range sigSet {
	// 	loglogrus.Log.Infof("[PBFT] 当前节点(%s) 搜集的第(%d)个数字签名:%v\n", nodeName, index, sig)
	// }

	// // 2.删除重复的签名
	// singleSigSet := make([]block.Signature, 0)
	// for _, sig := range sigSet { // 遍历所有数字签名
	// 	isDup := false
	// 	for _, singleSig := range singleSigSet { // 遍历已有的唯一签名
	// 		if reflect.DeepEqual(sig, singleSig) { // 该签名已经存在了
	// 			isDup = true
	// 			break
	// 		}
	// 	}
	// 	if !isDup { // 仅当该签名从未出现才会进行存储
	// 		singleSigSet = append(singleSigSet, sig)
	// 	}
	// }

	// for index, sig := range singleSigSet {
	// 	loglogrus.Log.Infof("[PBFT] 当前节点(%s) 有效的第(%d)个数字签名:%v\n", nodeName, index, sig)
	// }

	// // 3.总的有效数字签名个数需要 > 2*f (包含自己的数字签名)
	// sigValids := make([]bool, len(singleSigSet))
	// for i := 0; i < len(sigValids); i++ {
	// 	sigValids[i] = false
	// }

	// for index, sig := range singleSigSet {
	// 	for nodeID, _ := range nodeIDMap {
	// 		if ValidateSignature(blockID, nodeID, sig) {
	// 			sigValids[index] = true
	// 			break
	// 		}
	// 	}
	// }

	// for index, sig := range singleSigSet {
	// 	for _, nodeInfo := range state.CommissionNodes {
	// 		if ValidateSignature(blockID, nodeInfo.NodeID, sig) {
	// 			sigValids[index] = true
	// 			break
	// 		}
	// 	}
	// }
	// // 4.仅有通过验证的数字签名才会被保留
	// validSigSet := make([]block.Signature, 0)
	// for index, sigValid := range sigValids {
	// 	if sigValid {
	// 		validSigSet = append(validSigSet, singleSigSet[index])
	// 	}
	// }

	// if len(singleSigSet) >= 2*f {
	// 	*validSigs = singleSigSet
	// 	return true
	// } else {
	// 	loglogrus.Log.Infof("[pbft] 当前节点(%s) 无法从 prepare Msg 集合中搜集到针对区块(%x)的足够数量(当前数量:%d  目标数量:%d)的数字签名 \n", nodeName, blockHash, len(singleSigSet), 2*f+1)
	// 	return false
	// }

}

// 判断当前节点是否已经完成了commit共识阶段,可以进入下一reply阶段
// 1.判断是否已经完成prepare阶段
// 2.判断收集的commitMsg消息数是否足够(至少需要收集到2f条其他节点的commit消息)
func (state *State) committed(nodeName string, blockID common.Hash, validSigs *[]block.Signature) bool {
	if !state.prepared(nodeName, blockID, validSigs) {
		return false
	}

	if len(state.MsgLogs.CommitMsgs) < 2*f {
		return false
	}

	return true
}

// 传入消息进行json编码并计算hash值返回
func digest(object interface{}) (string, error) {
	msg, err := json.Marshal(object)

	if err != nil {
		return "", err
	}

	return com.Hash(msg), nil
}
