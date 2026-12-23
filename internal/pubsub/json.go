package pubsub

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishJSON[T any](
	ctx context.Context,
	ch *amqp.Channel,
	exchange,
	key string,
	val T,
) error {
	jsonData, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("json marshal: %w", err)
	}
	if err := ch.PublishWithContext(
		ctx,
		exchange,
		key,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/json",
			Body:        jsonData,
		},
	); err != nil {
		return fmt.Errorf("amqp publish with context: %w", err)
	}
	return nil
}

func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T),
) error {
	channel, queue, err := DeclareThenBind(
		conn,
		exchange,
		queueName,
		key,
		queueType,
	)
	if err != nil {
		return fmt.Errorf("declare then bind: %w", err)
	}

	dlvry, err := channel.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("channel consume: %w", err)
	}

	go func() error {
		for delivery := range dlvry {
			var data T
			if err := json.Unmarshal(delivery.Body, &data); err != nil {
				return fmt.Errorf("json unmarshal: %w", err)
			}
			handler(data)
			if err := delivery.Ack(false); err != nil {
				return fmt.Errorf("amqp delivery ack: %w", err)
			}
		}
		return nil
	}()
	return nil
}
