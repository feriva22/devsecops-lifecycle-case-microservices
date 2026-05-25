package main

import (
	"github.com/IBM/sarama"
	"go.opentelemetry.io/otel/propagation"
)

// kafkaHeaderCarrier implements propagation.TextMapCarrier for sarama messages
type kafkaHeaderCarrier struct {
	headers *[]sarama.RecordHeader
}

func newProducerCarrier(msg *sarama.ProducerMessage) propagation.TextMapCarrier {
	return &kafkaHeaderCarrier{headers: &msg.Headers}
}

func newConsumerCarrier(msg *sarama.ConsumerMessage) propagation.TextMapCarrier {
	h := make([]sarama.RecordHeader, len(msg.Headers))
	for i, header := range msg.Headers {
		h[i] = *header
	}
	return &kafkaHeaderCarrier{headers: &h}
}

func (c *kafkaHeaderCarrier) Get(key string) string {
	for _, h := range *c.headers {
		if string(h.Key) == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c *kafkaHeaderCarrier) Set(key, value string) {
	for i, h := range *c.headers {
		if string(h.Key) == key {
			(*c.headers)[i].Value = []byte(value)
			return
		}
	}
	*c.headers = append(*c.headers, sarama.RecordHeader{
		Key:   []byte(key),
		Value: []byte(value),
	})
}

func (c *kafkaHeaderCarrier) Keys() []string {
	keys := make([]string, len(*c.headers))
	for i, h := range *c.headers {
		keys[i] = string(h.Key)
	}
	return keys
}
