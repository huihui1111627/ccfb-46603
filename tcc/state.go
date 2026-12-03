package tcc

// ServiceKind 参与服务类型。
type ServiceKind string

const (
	KindMargin  ServiceKind = "margin"  // 保证金服务
	KindCargo   ServiceKind = "cargo"   // 货位服务
	KindParking ServiceKind = "parking" // 物流车位服务
)

// BranchState 参与方对“某事务的某一次预留”的本地状态机。
//
// 合法迁移只有：
//
//	NONE -> RESERVED（预留成功）
//	RESERVED -> CONFIRMED（确认）
//	RESERVED -> CANCELED（撤销）
//	NONE -> CANCELED（空撤销：撤销先于预留到达）
//
// 其余迁移全部拒绝并记入异常日志。
type BranchState string

const (
	StateNone      BranchState = "NONE"
	StateReserved  BranchState = "RESERVED"
	StateConfirmed BranchState = "CONFIRMED"
	StateCanceled  BranchState = "CANCELED"
)

// MsgType 协调者与参与方之间的消息。
type MsgType string

const (
	MsgPrepare MsgType = "PREPARE" // 预留 Try
	MsgConfirm MsgType = "CONFIRM" // 确认
	MsgCancel  MsgType = "CANCEL"  // 撤销
	MsgAck     MsgType = "ACK"     // 参与方回执
	MsgNack    MsgType = "NACK"    // 参与方拒绝（业务量不足等）
)

// ArrivalResult 是某条消息到达参与方/协调者时的处理结果分类，
// 网页用它给每条消息着色并统计次数。
type ArrivalResult string

const (
	ResultAccepted      ArrivalResult = "ACCEPTED"     // 正常接受并推进状态
	ResultDuplicate     ArrivalResult = "DUPLICATE"    // 重复请求，幂等返回同一结果
	ResultEmptyCancel   ArrivalResult = "EMPTY_CANCEL" // 空撤销：查无此预留，记成功
	ResultReject        ArrivalResult = "REJECT"       // 非法状态迁移，被拦截
	ResultNoRecordAlarm ArrivalResult = "ALARM"        // 确认时查无预留记录，单独报警
	ResultUnknownTxn    ArrivalResult = "UNKNOWN_TXN"  // 回执到达协调者但事务已清理（防御性记录）
)

// AbnormalKind 异常事件分类。
type AbnormalKind string

const (
	AbnInvalidTransition AbnormalKind = "INVALID_TRANSITION" // 非法状态迁移被拦
	AbnEmptyCancel       AbnormalKind = "EMPTY_CANCEL"       // 空撤销
	AbnConfirmNoRecord   AbnormalKind = "CONFIRM_NO_RECORD"  // 确认无预留（报警）
)

// BranchKey 唯一标识“某参与方上的某一次预留”。
// 同一事务里同一参与方出现多次（如买两个货位）时 branchID 不同，互不混淆。
type BranchKey struct {
	TxnID    string
	BranchID string
}

func (k BranchKey) String() string { return k.TxnID + "/" + k.BranchID }

// Message 网络上传输的消息。参与方回执通过 InReplyTo 关联原消息。
type Message struct {
	ID        int64
	From      string
	To        string
	Type      MsgType
	TxnID     string
	BranchID  string // 空表示整事务级消息（协调者一般不用）
	Resource  string // 资源标识：保证金买家ID / 货位ID / 车位池ID
	Service   ServiceKind
	Qty       int64  // 请求数量
	Granted   int64  // PREPARE 回执里实际预留到的数量；CONFIRM 携带确认数量
	Reason    string // NACK/拒绝原因
	InReplyTo int64
	// PhaseSeq 协调者发起该请求时的阶段代际（TxnWAL.DecisionSeq）。
	// 回执原样带回，协调者据此区分“本次重试的新回执”与“旧请求的迟到回执”。
	PhaseSeq int64
	SentAt   VTime
}

// BranchSpec 协调者发起一个事务分支的描述。
type BranchSpec struct {
	BranchID string
	Service  ServiceKind
	Resource string
	Qty      int64
	// AcceptPartial 仅对可部分预留的资源（车位）有意义：
	// true 表示接受少于请求量的预留结果；false 表示不足即整单撤销。
	AcceptPartial bool
}

// TxnSpec 一笔成交事务的完整描述。
type TxnSpec struct {
	TxnID    string
	Branches []BranchSpec
}
