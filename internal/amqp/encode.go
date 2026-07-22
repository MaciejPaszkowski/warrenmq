package amqp

// EncodeConnectionStart builds the Connection.Start method args.
func EncodeConnectionStart(versionMajor, versionMinor uint8, serverProperties Table, mechanisms, locales string) []byte {
	w := NewWriter()
	w.WriteUint8(versionMajor)
	w.WriteUint8(versionMinor)
	w.WriteTable(serverProperties)
	w.WriteLongStr([]byte(mechanisms))
	w.WriteLongStr([]byte(locales))
	return w.Bytes()
}

// EncodeConnectionTune builds the Connection.Tune method args.
func EncodeConnectionTune(channelMax uint16, frameMax uint32, heartbeat uint16) []byte {
	w := NewWriter()
	w.WriteUint16(channelMax)
	w.WriteUint32(frameMax)
	w.WriteUint16(heartbeat)
	return w.Bytes()
}

// EncodeConnectionOpenOk builds the Connection.OpenOk method args.
func EncodeConnectionOpenOk(reserved []byte) []byte {
	w := NewWriter()
	w.WriteLongStr(reserved)
	return w.Bytes()
}

// EncodeConnectionClose builds the Connection.Close method args.
func EncodeConnectionClose(code uint16, text string, classID, methodID uint16) []byte {
	w := NewWriter()
	w.WriteUint16(code)
	w.WriteShortStr(text)
	w.WriteUint16(classID)
	w.WriteUint16(methodID)
	return w.Bytes()
}

// EncodeChannelOpenOk builds the Channel.OpenOk method args.
func EncodeChannelOpenOk(reserved []byte) []byte {
	w := NewWriter()
	w.WriteLongStr(reserved)
	return w.Bytes()
}

// EncodeChannelCloseOk builds the Channel.CloseOk method args.
func EncodeChannelCloseOk() []byte { return nil }

// EncodeChannelClose builds the Channel.Close method args.
func EncodeChannelClose(code uint16, text string, classID, methodID uint16) []byte {
	w := NewWriter()
	w.WriteUint16(code)
	w.WriteShortStr(text)
	w.WriteUint16(classID)
	w.WriteUint16(methodID)
	return w.Bytes()
}

// EncodeExchangeDeclareOk builds the Exchange.DeclareOk method args.
func EncodeExchangeDeclareOk() []byte { return nil }

// EncodeExchangeDeleteOk builds the Exchange.DeleteOk method args.
func EncodeExchangeDeleteOk() []byte { return nil }

// EncodeExchangeBindOk builds the Exchange.BindOk method args.
func EncodeExchangeBindOk() []byte { return nil }

// EncodeExchangeUnbindOk builds the Exchange.UnbindOk method args.
func EncodeExchangeUnbindOk() []byte { return nil }

// EncodeQueueDeclareOk builds the Queue.DeclareOk method args.
func EncodeQueueDeclareOk(queue string, messageCount, consumerCount uint32) []byte {
	w := NewWriter()
	w.WriteShortStr(queue)
	w.WriteUint32(messageCount)
	w.WriteUint32(consumerCount)
	return w.Bytes()
}

// EncodeQueueBindOk builds the Queue.BindOk method args.
func EncodeQueueBindOk() []byte { return nil }

// EncodeQueueUnbindOk builds the Queue.UnbindOk method args.
func EncodeQueueUnbindOk() []byte { return nil }

// EncodeQueuePurgeOk builds the Queue.PurgeOk method args.
func EncodeQueuePurgeOk(count uint32) []byte {
	w := NewWriter()
	w.WriteUint32(count)
	return w.Bytes()
}

// EncodeQueueDeleteOk builds the Queue.DeleteOk method args.
func EncodeQueueDeleteOk(count uint32) []byte {
	w := NewWriter()
	w.WriteUint32(count)
	return w.Bytes()
}

// EncodeBasicConsumeOk builds the Basic.ConsumeOk method args.
func EncodeBasicConsumeOk(tag string) []byte {
	w := NewWriter()
	w.WriteShortStr(tag)
	return w.Bytes()
}

// EncodeBasicCancelOk builds the Basic.CancelOk method args.
func EncodeBasicCancelOk(tag string) []byte {
	w := NewWriter()
	w.WriteShortStr(tag)
	return w.Bytes()
}

// EncodeBasicDeliver builds the Basic.Deliver method args.
func EncodeBasicDeliver(consumerTag string, deliveryTag uint64, redelivered bool, exchange, routingKey string) []byte {
	w := NewWriter()
	w.WriteShortStr(consumerTag)
	w.WriteUint64(deliveryTag)
	bits := byte(0)
	if redelivered {
		bits |= 1 << 0
	}
	w.WriteUint8(bits)
	w.WriteShortStr(exchange)
	w.WriteShortStr(routingKey)
	return w.Bytes()
}

// EncodeBasicGetOk builds the Basic.GetOk method args.
func EncodeBasicGetOk(deliveryTag uint64, redelivered bool, exchange, routingKey string, messageCount uint32) []byte {
	w := NewWriter()
	w.WriteUint64(deliveryTag)
	bits := byte(0)
	if redelivered {
		bits |= 1 << 0
	}
	w.WriteUint8(bits)
	w.WriteShortStr(exchange)
	w.WriteShortStr(routingKey)
	w.WriteUint32(messageCount)
	return w.Bytes()
}

// EncodeBasicGet builds the Basic.Get method args.
func EncodeBasicGet(queue string, noAck bool) []byte {
	w := NewWriter()
	w.WriteUint16(0)
	w.WriteShortStr(queue)
	bits := byte(0)
	if noAck {
		bits = 1
	}
	w.WriteUint8(bits)
	return w.Bytes()
}

// EncodeBasicGetEmpty builds the Basic.GetEmpty method args.
func EncodeBasicGetEmpty(reserved string) []byte {
	w := NewWriter()
	w.WriteShortStr(reserved)
	return w.Bytes()
}

// EncodeBasicReturn builds the Basic.Return method args.
func EncodeBasicReturn(code uint16, text, exchange, routingKey string) []byte {
	w := NewWriter()
	w.WriteUint16(code)
	w.WriteShortStr(text)
	w.WriteShortStr(exchange)
	w.WriteShortStr(routingKey)
	return w.Bytes()
}

// EncodeBasicQosOk builds the Basic.QosOk method args.
func EncodeBasicQosOk() []byte { return nil }

// EncodeBasicRecoverOk builds the Basic.RecoverOk method args.
func EncodeBasicRecoverOk() []byte { return nil }

// EncodeConfirmSelectOk builds the Confirm.SelectOk method args.
func EncodeConfirmSelectOk() []byte { return nil }

// EncodeConnectionStartOk builds the Connection.StartOk method args.
func EncodeConnectionStartOk(clientProperties Table, mechanism string, response []byte, locale string) []byte {
	w := NewWriter()
	w.WriteTable(clientProperties)
	w.WriteShortStr(mechanism)
	w.WriteLongStr(response)
	w.WriteShortStr(locale)
	return w.Bytes()
}

// EncodeConnectionTuneOk builds the Connection.TuneOk method args.
func EncodeConnectionTuneOk(channelMax uint16, frameMax uint32, heartbeat uint16) []byte {
	w := NewWriter()
	w.WriteUint16(channelMax)
	w.WriteUint32(frameMax)
	w.WriteUint16(heartbeat)
	return w.Bytes()
}

// EncodeConnectionOpen builds the Connection.Open method args.
func EncodeConnectionOpen(vhost, reserved string, insist bool) []byte {
	w := NewWriter()
	w.WriteShortStr(vhost)
	w.WriteShortStr(reserved)
	bits := byte(0)
	if insist {
		bits |= 1 << 0
	}
	w.WriteUint8(bits)
	return w.Bytes()
}

// EncodeChannelOpen builds the Channel.Open method args.
func EncodeChannelOpen(reserved string) []byte {
	w := NewWriter()
	w.WriteShortStr(reserved)
	return w.Bytes()
}

// EncodeBasicPublish builds the Basic.Publish method args.
func EncodeBasicPublish(ticket uint16, exchange, routingKey string, mandatory, immediate bool) []byte {
	w := NewWriter()
	w.WriteUint16(ticket)
	w.WriteShortStr(exchange)
	w.WriteShortStr(routingKey)
	bits := byte(0)
	if mandatory {
		bits |= 1 << 0
	}
	if immediate {
		bits |= 1 << 1
	}
	w.WriteUint8(bits)
	return w.Bytes()
}
