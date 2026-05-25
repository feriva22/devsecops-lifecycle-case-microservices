package main

import (
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/propagation"
)

type amqpCarrier struct {
	headers amqp.Table
}

func newAMQPCarrier(headers amqp.Table) propagation.TextMapCarrier {
	return &amqpCarrier{headers: headers}
}

func (c *amqpCarrier) Get(key string) string {
	if val, ok := c.headers[key]; ok {
		if s, ok := val.(string); ok {
			return s
		}
	}
	return ""
}

func (c *amqpCarrier) Set(key, value string) {
	c.headers[key] = value
}

func (c *amqpCarrier) Keys() []string {
	keys := make([]string, 0, len(c.headers))
	for k := range c.headers {
		keys = append(keys, k)
	}
	return keys
}
