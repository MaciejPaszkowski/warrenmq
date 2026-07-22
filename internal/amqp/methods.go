package amqp

import "fmt"

// Method is a decoded AMQP method.
type Method interface {
	ClassID() uint16
	MethodID() uint16
}

// MethodHeader carries class/method ids of an undecoded method.
type MethodHeader struct {
	ClassID  uint16
	MethodID uint16
}

// MConnectionStartOk decoded.
type ConnectionStartOk struct {
	ClientProperties Table
	Mechanism        string
	Response         []byte
	Locale           string
}

func (m *ConnectionStartOk) ClassID() uint16  { return ClassConnection }
func (m *ConnectionStartOk) MethodID() uint16 { return MConnectionStartOk }

// MConnectionTuneOk decoded.
type ConnectionTuneOk struct {
	ChannelMax uint16
	FrameMax   uint32
	Heartbeat  uint16
}

func (m *ConnectionTuneOk) ClassID() uint16  { return ClassConnection }
func (m *ConnectionTuneOk) MethodID() uint16 { return MConnectionTuneOk }

// MConnectionOpen decoded.
type ConnectionOpen struct {
	VirtualHost string
}

func (m *ConnectionOpen) ClassID() uint16  { return ClassConnection }
func (m *ConnectionOpen) MethodID() uint16 { return MConnectionOpen }

// MConnectionClose decoded.
type ConnectionClose struct {
	ReplyCode       uint16
	ReplyText       string
	FailingClassID  uint16
	FailingMethodID uint16
}

func (m *ConnectionClose) ClassID() uint16  { return ClassConnection }
func (m *ConnectionClose) MethodID() uint16 { return MConnectionClose }

// MConnectionCloseOk decoded.
type ConnectionCloseOk struct{}

func (m *ConnectionCloseOk) ClassID() uint16  { return ClassConnection }
func (m *ConnectionCloseOk) MethodID() uint16 { return MConnectionCloseOk }

// MChannelOpen decoded.
type ChannelOpen struct {
	Reserved1 string
}

func (m *ChannelOpen) ClassID() uint16  { return ClassChannel }
func (m *ChannelOpen) MethodID() uint16 { return MChannelOpen }

// MChannelClose decoded.
type ChannelClose struct {
	ReplyCode       uint16
	ReplyText       string
	FailingClassID  uint16
	FailingMethodID uint16
}

func (m *ChannelClose) ClassID() uint16  { return ClassChannel }
func (m *ChannelClose) MethodID() uint16 { return MChannelClose }

// MChannelCloseOk decoded.
type ChannelCloseOk struct{}

func (m *ChannelCloseOk) ClassID() uint16  { return ClassChannel }
func (m *ChannelCloseOk) MethodID() uint16 { return MChannelCloseOk }

// MExchangeDeclare decoded.
type ExchangeDeclare struct {
	Reserved1  uint16
	Exchange   string
	Type       string
	Passive    bool
	Durable    bool
	AutoDelete bool
	Internal   bool
	NoWait     bool
	Arguments  Table
}

func (m *ExchangeDeclare) ClassID() uint16  { return ClassExchange }
func (m *ExchangeDeclare) MethodID() uint16 { return MExchangeDeclare }

// MExchangeDelete decoded.
type ExchangeDelete struct {
	Reserved1 uint16
	Exchange  string
	IfUnused  bool
	NoWait    bool
}

func (m *ExchangeDelete) ClassID() uint16  { return ClassExchange }
func (m *ExchangeDelete) MethodID() uint16 { return MExchangeDelete }

// MExchangeBind decoded.
type ExchangeBind struct {
	Reserved1   uint16
	Destination string
	Source      string
	RoutingKey  string
	NoWait      bool
	Arguments   Table
}

func (m *ExchangeBind) ClassID() uint16  { return ClassExchange }
func (m *ExchangeBind) MethodID() uint16 { return MExchangeBind }

// ExchangeUnbind decoded, same shape as ExchangeBind but distinct method id.
type ExchangeUnbind struct {
	Reserved1   uint16
	Destination string
	Source      string
	RoutingKey  string
	NoWait      bool
	Arguments   Table
}

func (m *ExchangeUnbind) ClassID() uint16  { return ClassExchange }
func (m *ExchangeUnbind) MethodID() uint16 { return MExchangeUnbind }

// MQueueDeclare decoded.
type QueueDeclare struct {
	Reserved1  uint16
	Queue      string
	Passive    bool
	Durable    bool
	Exclusive  bool
	AutoDelete bool
	NoWait     bool
	Arguments  Table
}

func (m *QueueDeclare) ClassID() uint16  { return ClassQueue }
func (m *QueueDeclare) MethodID() uint16 { return MQueueDeclare }

// MQueueBind decoded.
type QueueBind struct {
	Reserved1  uint16
	Queue      string
	Exchange   string
	RoutingKey string
	NoWait     bool
	Arguments  Table
}

func (m *QueueBind) ClassID() uint16  { return ClassQueue }
func (m *QueueBind) MethodID() uint16 { return MQueueBind }

// MQueueUnbind decoded, same shape as MQueueBind but no no-wait.
type QueueUnbind struct {
	Reserved1  uint16
	Queue      string
	Exchange   string
	RoutingKey string
	Arguments  Table
}

func (m *QueueUnbind) ClassID() uint16  { return ClassQueue }
func (m *QueueUnbind) MethodID() uint16 { return MQueueUnbind }

// MQueuePurge decoded.
type QueuePurge struct {
	Reserved1 uint16
	Queue     string
	NoWait    bool
}

func (m *QueuePurge) ClassID() uint16  { return ClassQueue }
func (m *QueuePurge) MethodID() uint16 { return MQueuePurge }

// MQueueDelete decoded.
type QueueDelete struct {
	Reserved1 uint16
	Queue     string
	IfUnused  bool
	IfEmpty   bool
	NoWait    bool
}

func (m *QueueDelete) ClassID() uint16  { return ClassQueue }
func (m *QueueDelete) MethodID() uint16 { return MQueueDelete }

// MBasicQos decoded.
type BasicQos struct {
	PrefetchSize  uint32
	PrefetchCount uint16
	Global        bool
}

func (m *BasicQos) ClassID() uint16  { return ClassBasic }
func (m *BasicQos) MethodID() uint16 { return MBasicQos }

// MBasicConsume decoded.
type BasicConsume struct {
	Reserved1   uint16
	Queue       string
	ConsumerTag string
	NoLocal     bool
	NoAck       bool
	Exclusive   bool
	NoWait      bool
	Arguments   Table
}

func (m *BasicConsume) ClassID() uint16  { return ClassBasic }
func (m *BasicConsume) MethodID() uint16 { return MBasicConsume }

// MBasicCancel decoded.
type BasicCancel struct {
	ConsumerTag string
	NoWait      bool
}

func (m *BasicCancel) ClassID() uint16  { return ClassBasic }
func (m *BasicCancel) MethodID() uint16 { return MBasicCancel }

// MBasicPublish decoded.
type BasicPublish struct {
	Reserved1  uint16
	Exchange   string
	RoutingKey string
	Mandatory  bool
	Immediate  bool
}

func (m *BasicPublish) ClassID() uint16  { return ClassBasic }
func (m *BasicPublish) MethodID() uint16 { return MBasicPublish }

// MBasicGet decoded.
type BasicGet struct {
	Reserved1 uint16
	Queue     string
	NoAck     bool
}

func (m *BasicGet) ClassID() uint16  { return ClassBasic }
func (m *BasicGet) MethodID() uint16 { return MBasicGet }

// MBasicAck decoded.
type BasicAck struct {
	DeliveryTag uint64
	Multiple    bool
}

func (m *BasicAck) ClassID() uint16  { return ClassBasic }
func (m *BasicAck) MethodID() uint16 { return MBasicAck }

// MBasicNack decoded (RabbitMQ extension).
type BasicNack struct {
	DeliveryTag uint64
	Multiple    bool
	Requeue     bool
}

func (m *BasicNack) ClassID() uint16  { return ClassBasic }
func (m *BasicNack) MethodID() uint16 { return MBasicNack }

// MBasicReject decoded.
type BasicReject struct {
	DeliveryTag uint64
	Requeue     bool
}

func (m *BasicReject) ClassID() uint16  { return ClassBasic }
func (m *BasicReject) MethodID() uint16 { return MBasicReject }

// MBasicRecover decoded.
type BasicRecover struct {
	Requeue bool
}

func (m *BasicRecover) ClassID() uint16  { return ClassBasic }
func (m *BasicRecover) MethodID() uint16 { return MBasicRecover }

// MConfirmSelect decoded.
type ConfirmSelect struct {
	NoWait bool
}

func (m *ConfirmSelect) ClassID() uint16  { return ClassConfirm }
func (m *ConfirmSelect) MethodID() uint16 { return MConfirmSelect }

// DecodeMethod decodes a METHOD frame payload into a typed Method.
func DecodeMethod(payload []byte) (Method, error) {
	r := NewReader(payload)
	classID, err := r.ReadUint16()
	if err != nil {
		return nil, err
	}
	methodID, err := r.ReadUint16()
	if err != nil {
		return nil, err
	}
	args := r.buf[r.pos:]
	return decodeMethodArgs(classID, methodID, args)
}

func decodeMethodArgs(classID, methodID uint16, args []byte) (Method, error) {
	r := NewReader(args)
	switch uint32(classID)<<16 | uint32(methodID) {
	case ClassConnection<<16 | MConnectionStartOk:
		m := &ConnectionStartOk{}
		if err := readFields(r, func(r *Reader) error {
			tbl, err := r.ReadTable()
			m.ClientProperties = tbl
			return err
		}, func(r *Reader) error {
			s, err := r.ReadShortStr()
			m.Mechanism = s
			return err
		}, func(r *Reader) error {
			b, err := r.ReadLongStr()
			m.Response = b
			return err
		}, func(r *Reader) error {
			s, err := r.ReadShortStr()
			m.Locale = s
			return err
		}); err != nil {
			return nil, err
		}
		return m, nil

	case ClassConnection<<16 | MConnectionTuneOk:
		m := &ConnectionTuneOk{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.ChannelMax = v; return err },
			func(r *Reader) error { v, err := r.ReadUint32(); m.FrameMax = v; return err },
			func(r *Reader) error { v, err := r.ReadUint16(); m.Heartbeat = v; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassConnection<<16 | MConnectionOpen:
		m := &ConnectionOpen{}
		if err := readFields(r,
			func(r *Reader) error { s, err := r.ReadShortStr(); m.VirtualHost = s; return err },
			func(r *Reader) error { _, err := r.ReadShortStr(); return err },
			func(r *Reader) error { _, err := r.ReadBits(1); return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassConnection<<16 | MConnectionClose:
		m := &ConnectionClose{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.ReplyCode = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.ReplyText = s; return err },
			func(r *Reader) error { v, err := r.ReadUint16(); m.FailingClassID = v; return err },
			func(r *Reader) error { v, err := r.ReadUint16(); m.FailingMethodID = v; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassConnection<<16 | MConnectionCloseOk:
		return &ConnectionCloseOk{}, nil

	case ClassChannel<<16 | MChannelOpen:
		m := &ChannelOpen{}
		if err := readFields(r,
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Reserved1 = s; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassChannel<<16 | MChannelClose:
		m := &ChannelClose{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.ReplyCode = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.ReplyText = s; return err },
			func(r *Reader) error { v, err := r.ReadUint16(); m.FailingClassID = v; return err },
			func(r *Reader) error { v, err := r.ReadUint16(); m.FailingMethodID = v; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassChannel<<16 | MChannelCloseOk:
		return &ChannelCloseOk{}, nil

	case ClassExchange<<16 | MExchangeDeclare:
		m := &ExchangeDeclare{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Exchange = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Type = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(5)
				m.Passive, m.Durable, m.AutoDelete, m.Internal, m.NoWait = b[0], b[1], b[2], b[3], b[4]
				return err
			},
			func(r *Reader) error { t, err := r.ReadTable(); m.Arguments = t; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassExchange<<16 | MExchangeDelete:
		m := &ExchangeDelete{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Exchange = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(2)
				m.IfUnused, m.NoWait = b[0], b[1]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassExchange<<16 | MExchangeBind:
		m := &ExchangeBind{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Destination = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Source = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.RoutingKey = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.NoWait = b[0]
				return err
			},
			func(r *Reader) error { t, err := r.ReadTable(); m.Arguments = t; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassExchange<<16 | MExchangeUnbind:
		m := &ExchangeUnbind{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Destination = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Source = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.RoutingKey = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.NoWait = b[0]
				return err
			},
			func(r *Reader) error { t, err := r.ReadTable(); m.Arguments = t; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassQueue<<16 | MQueueDeclare:
		m := &QueueDeclare{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Queue = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(5)
				m.Passive, m.Durable, m.Exclusive, m.AutoDelete, m.NoWait = b[0], b[1], b[2], b[3], b[4]
				return err
			},
			func(r *Reader) error { t, err := r.ReadTable(); m.Arguments = t; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassQueue<<16 | MQueueBind:
		m := &QueueBind{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Queue = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Exchange = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.RoutingKey = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.NoWait = b[0]
				return err
			},
			func(r *Reader) error { t, err := r.ReadTable(); m.Arguments = t; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassQueue<<16 | MQueueUnbind:
		m := &QueueUnbind{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Queue = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Exchange = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.RoutingKey = s; return err },
			func(r *Reader) error { t, err := r.ReadTable(); m.Arguments = t; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassQueue<<16 | MQueuePurge:
		m := &QueuePurge{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Queue = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.NoWait = b[0]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassQueue<<16 | MQueueDelete:
		m := &QueueDelete{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Queue = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(3)
				m.IfUnused, m.IfEmpty, m.NoWait = b[0], b[1], b[2]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassBasic<<16 | MBasicQos:
		m := &BasicQos{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint32(); m.PrefetchSize = v; return err },
			func(r *Reader) error { v, err := r.ReadUint16(); m.PrefetchCount = v; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.Global = b[0]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassBasic<<16 | MBasicConsume:
		m := &BasicConsume{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Queue = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.ConsumerTag = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(4)
				m.NoLocal, m.NoAck, m.Exclusive, m.NoWait = b[0], b[1], b[2], b[3]
				return err
			},
			func(r *Reader) error { t, err := r.ReadTable(); m.Arguments = t; return err },
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassBasic<<16 | MBasicCancel:
		m := &BasicCancel{}
		if err := readFields(r,
			func(r *Reader) error { s, err := r.ReadShortStr(); m.ConsumerTag = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.NoWait = b[0]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassBasic<<16 | MBasicPublish:
		m := &BasicPublish{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Exchange = s; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.RoutingKey = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(2)
				m.Mandatory, m.Immediate = b[0], b[1]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassBasic<<16 | MBasicGet:
		m := &BasicGet{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint16(); m.Reserved1 = v; return err },
			func(r *Reader) error { s, err := r.ReadShortStr(); m.Queue = s; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.NoAck = b[0]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassBasic<<16 | MBasicAck:
		m := &BasicAck{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint64(); m.DeliveryTag = v; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.Multiple = b[0]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassBasic<<16 | MBasicNack:
		m := &BasicNack{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint64(); m.DeliveryTag = v; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(2)
				m.Multiple, m.Requeue = b[0], b[1]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassBasic<<16 | MBasicReject:
		m := &BasicReject{}
		if err := readFields(r,
			func(r *Reader) error { v, err := r.ReadUint64(); m.DeliveryTag = v; return err },
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.Requeue = b[0]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassBasic<<16 | MBasicRecover:
		m := &BasicRecover{}
		if err := readFields(r,
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.Requeue = b[0]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil

	case ClassConfirm<<16 | MConfirmSelect:
		m := &ConfirmSelect{}
		if err := readFields(r,
			func(r *Reader) error {
				b, err := r.ReadBits(1)
				m.NoWait = b[0]
				return err
			},
		); err != nil {
			return nil, err
		}
		return m, nil
	}

	return nil, fmt.Errorf("amqp: unknown method class=%d method=%d", classID, methodID)
}

// readFields runs each reader function in order, stopping on the first error.
// It is a tiny helper to keep method decoders linear and readable.
func readFields(r *Reader, fns ...func(*Reader) error) error {
	for _, fn := range fns {
		if err := fn(r); err != nil {
			return err
		}
	}
	return nil
}
