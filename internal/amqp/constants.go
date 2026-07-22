// Package amqp contains AMQP 0.9.1 protocol primitives, frame codec,
// method codec and data structures shared across the broker.
package amqp

// Frame types as defined in AMQP 0.9.1.
const (
	FrameMethod    = 1
	FrameHeader    = 2
	FrameBody      = 3
	FrameHeartbeat = 8
)

// FrameEnd is the frame terminator octet.
const FrameEnd = 0xCE

// Class IDs.
const (
	ClassConnection = 10
	ClassChannel    = 20
	ClassExchange   = 40
	ClassQueue      = 50
	ClassBasic      = 60
	ClassConfirm    = 85
)

// Method IDs use the M prefix to avoid clashes with method structs below.

// Connection methods.
const (
	MConnectionStart    = 10
	MConnectionStartOk  = 11
	MConnectionSecure   = 20
	MConnectionSecureOk = 21
	MConnectionTune     = 30
	MConnectionTuneOk   = 31
	MConnectionOpen     = 40
	MConnectionOpenOk   = 41
	MConnectionClose    = 50
	MConnectionCloseOk  = 51
)

// Channel methods.
const (
	MChannelOpen    = 10
	MChannelOpenOk  = 11
	MChannelFlow    = 20
	MChannelFlowOk  = 21
	MChannelClose   = 40
	MChannelCloseOk = 41
)

// Exchange methods.
const (
	MExchangeDeclare   = 10
	MExchangeDeclareOk = 11
	MExchangeDelete    = 20
	MExchangeDeleteOk  = 21
	MExchangeBind      = 30
	MExchangeBindOk    = 31
	MExchangeUnbind    = 40
	MExchangeUnbindOk  = 51
)

// Queue methods.
const (
	MQueueDeclare   = 10
	MQueueDeclareOk = 11
	MQueueBind      = 20
	MQueueBindOk    = 21
	MQueuePurge     = 30
	MQueuePurgeOk   = 31
	MQueueDelete    = 40
	MQueueDeleteOk  = 41
	MQueueUnbind    = 50
	MQueueUnbindOk  = 51
)

// Basic methods.
const (
	MBasicQos       = 10
	MBasicQosOk     = 11
	MBasicConsume   = 20
	MBasicConsumeOk = 21
	MBasicCancel    = 30
	MBasicCancelOk  = 31
	MBasicPublish   = 40
	MBasicReturn    = 50
	MBasicDeliver   = 60
	MBasicGet       = 70
	MBasicGetOk     = 71
	MBasicGetEmpty  = 72
	MBasicAck       = 80
	MBasicReject    = 90
	MBasicRecover   = 110
	MBasicRecoverOk = 111
	MBasicNack      = 120
)

// Confirm methods.
const (
	MConfirmSelect   = 10
	MConfirmSelectOk = 11
)

// Delivery modes.
const (
	DeliveryNonPersistent = 1
	DeliveryPersistent    = 2
)

// Exchange types.
const (
	ExchangeDirect  = "direct"
	ExchangeFanout  = "fanout"
	ExchangeTopic   = "topic"
	ExchangeHeaders = "headers"
)

// AMQP 0-9-1 Reply / Error codes.
const (
	ReplySuccess            = 200
	ReplyContentTooLarge    = 311
	ReplyNoRoute            = 312
	ReplyNoConsumers        = 313
	ReplyAccessRefused      = 403
	ReplyNotFound           = 404
	ReplyResourceLocked     = 405
	ReplyPreconditionFailed = 406
	ReplyFrameError         = 501
	ReplySyntaxError        = 502
	ReplyCommandInvalid     = 503
	ReplyChannelError       = 504
	ReplyUnexpectedFrame    = 505
	ReplyResourceError      = 506
	ReplyNotAllowed         = 530
	ReplyNotImplemented     = 540
	ReplyInternalError      = 541
)
