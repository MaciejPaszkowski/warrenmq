package amqp

import "errors"

// Table is an AMQP field table (ordered-ish map[string]interface{}).
type Table map[string]interface{}

// Timestamp represents an AMQP timestamp field. It is distinct from int64 so
// field tables can encode it with the AMQP 'T' type marker.
type Timestamp int64

// MessageProperties holds the AMQP basic.properties fields.
type MessageProperties struct {
	ContentType     string
	ContentEncoding string
	Headers         Table
	DeliveryMode    uint8
	Priority        uint8
	CorrelationID   string
	ReplyTo         string
	Expiration      string
	MessageID       string
	Timestamp       int64
	Type            string
	UserID          string
	AppID           string
	ClusterID       string
}

// Property flag bits as defined by AMQP 0.9.1.
const (
	PropContentType     = 1 << 15
	PropContentEncoding = 1 << 14
	PropHeaders         = 1 << 13
	PropDeliveryMode    = 1 << 12
	PropPriority        = 1 << 11
	PropCorrelationID   = 1 << 10
	PropReplyTo         = 1 << 9
	PropExpiration      = 1 << 8
	PropMessageID       = 1 << 7
	PropTimestamp       = 1 << 6
	PropType            = 1 << 5
	PropUserID          = 1 << 4
	PropAppID           = 1 << 3
	PropClusterID       = 1 << 2
)

// EncodeHeader returns the AMQP content header frame payload for a message
// of the given total body size and properties.
func (p *MessageProperties) EncodeHeader(classID uint16, bodySize uint64) []byte {
	w := NewWriter()
	w.WriteUint16(classID)
	w.WriteUint16(0) // weight
	w.WriteUint64(bodySize)

	var flags uint16
	if p.ContentType != "" {
		flags |= PropContentType
	}
	if p.ContentEncoding != "" {
		flags |= PropContentEncoding
	}
	if p.Headers != nil {
		flags |= PropHeaders
	}
	if p.DeliveryMode != 0 {
		flags |= PropDeliveryMode
	}
	if p.Priority != 0 {
		flags |= PropPriority
	}
	if p.CorrelationID != "" {
		flags |= PropCorrelationID
	}
	if p.ReplyTo != "" {
		flags |= PropReplyTo
	}
	if p.Expiration != "" {
		flags |= PropExpiration
	}
	if p.MessageID != "" {
		flags |= PropMessageID
	}
	if p.Timestamp != 0 {
		flags |= PropTimestamp
	}
	if p.Type != "" {
		flags |= PropType
	}
	if p.UserID != "" {
		flags |= PropUserID
	}
	if p.AppID != "" {
		flags |= PropAppID
	}
	if p.ClusterID != "" {
		flags |= PropClusterID
	}
	w.WriteUint16(flags)

	if flags&PropContentType != 0 {
		w.WriteShortStr(p.ContentType)
	}
	if flags&PropContentEncoding != 0 {
		w.WriteShortStr(p.ContentEncoding)
	}
	if flags&PropHeaders != 0 {
		w.WriteTable(p.Headers)
	}
	if flags&PropDeliveryMode != 0 {
		w.WriteUint8(p.DeliveryMode)
	}
	if flags&PropPriority != 0 {
		w.WriteUint8(p.Priority)
	}
	if flags&PropCorrelationID != 0 {
		w.WriteShortStr(p.CorrelationID)
	}
	if flags&PropReplyTo != 0 {
		w.WriteShortStr(p.ReplyTo)
	}
	if flags&PropExpiration != 0 {
		w.WriteShortStr(p.Expiration)
	}
	if flags&PropMessageID != 0 {
		w.WriteShortStr(p.MessageID)
	}
	if flags&PropTimestamp != 0 {
		w.WriteInt64(p.Timestamp)
	}
	if flags&PropType != 0 {
		w.WriteShortStr(p.Type)
	}
	if flags&PropUserID != 0 {
		w.WriteShortStr(p.UserID)
	}
	if flags&PropAppID != 0 {
		w.WriteShortStr(p.AppID)
	}
	if flags&PropClusterID != 0 {
		w.WriteShortStr(p.ClusterID)
	}
	return w.Bytes()
}

// DecodeHeader parses a content header payload produced by EncodeHeader and
// returns the body size and properties.
func DecodeHeader(payload []byte) (classID uint16, bodySize uint64, props *MessageProperties, err error) {
	r := NewReader(payload)
	classID, err = r.ReadUint16()
	if err != nil {
		return 0, 0, nil, err
	}
	weight, err := r.ReadUint16()
	if err != nil {
		return 0, 0, nil, err
	}
	if weight != 0 {
		return 0, 0, nil, errors.New("amqp: non-zero weight in content header")
	}
	bodySize, err = r.ReadUint64()
	if err != nil {
		return 0, 0, nil, err
	}
	flags, err := r.ReadUint16()
	if err != nil {
		return 0, 0, nil, err
	}
	props = &MessageProperties{}
	if flags&PropContentType != 0 {
		if props.ContentType, err = r.ReadShortStr(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropContentEncoding != 0 {
		if props.ContentEncoding, err = r.ReadShortStr(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropHeaders != 0 {
		if props.Headers, err = r.ReadTable(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropDeliveryMode != 0 {
		if props.DeliveryMode, err = r.ReadUint8(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropPriority != 0 {
		if props.Priority, err = r.ReadUint8(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropCorrelationID != 0 {
		if props.CorrelationID, err = r.ReadShortStr(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropReplyTo != 0 {
		if props.ReplyTo, err = r.ReadShortStr(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropExpiration != 0 {
		if props.Expiration, err = r.ReadShortStr(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropMessageID != 0 {
		if props.MessageID, err = r.ReadShortStr(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropTimestamp != 0 {
		if props.Timestamp, err = r.ReadInt64(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropType != 0 {
		if props.Type, err = r.ReadShortStr(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropUserID != 0 {
		if props.UserID, err = r.ReadShortStr(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropAppID != 0 {
		if props.AppID, err = r.ReadShortStr(); err != nil {
			return 0, 0, nil, err
		}
	}
	if flags&PropClusterID != 0 {
		if props.ClusterID, err = r.ReadShortStr(); err != nil {
			return 0, 0, nil, err
		}
	}
	return classID, bodySize, props, nil
}
