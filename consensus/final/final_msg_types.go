package final

import (
	"ELASTICO/Elastico/block"
	"ELASTICO/Elastico/common"
)

// FinalBlockMsg 是最终区块消息
type FinalBlockMsg struct {
	NodeName string        `json:"nodeName"`
	NodeID   common.NodeID `json:"nodeID"`
	Block    *block.Block  `json:"block"`
}
