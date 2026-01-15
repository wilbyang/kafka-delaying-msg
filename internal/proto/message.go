package proto

// DelayedMessage represents a message to be delivered after a delay.
type DelayedMessage struct {
	Id           string            `json:"id"`
	TargetTopic  string            `json:"target_topic"`
	Payload      []byte            `json:"payload"`
	DelaySeconds int64             `json:"delay_seconds"`
	CreateTime   int64             `json:"create_time"`
	DeliverTime  int64             `json:"deliver_time"`
	OriginalKey  string            `json:"original_key"`
	Headers      map[string]string `json:"headers"`
}

func (x *DelayedMessage) GetId() string {
	if x != nil {
		return x.Id
	}
	return ""
}

func (x *DelayedMessage) GetTargetTopic() string {
	if x != nil {
		return x.TargetTopic
	}
	return ""
}

func (x *DelayedMessage) GetPayload() []byte {
	if x != nil {
		return x.Payload
	}
	return nil
}

func (x *DelayedMessage) GetDelaySeconds() int64 {
	if x != nil {
		return x.DelaySeconds
	}
	return 0
}

func (x *DelayedMessage) GetCreateTime() int64 {
	if x != nil {
		return x.CreateTime
	}
	return 0
}

func (x *DelayedMessage) GetDeliverTime() int64 {
	if x != nil {
		return x.DeliverTime
	}
	return 0
}

func (x *DelayedMessage) GetOriginalKey() string {
	if x != nil {
		return x.OriginalKey
	}
	return ""
}

func (x *DelayedMessage) GetHeaders() map[string]string {
	if x != nil {
		return x.Headers
	}
	return nil
}
