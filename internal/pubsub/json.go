package pubsub

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type AckType int

const (
	Ack AckType = iota
	NackRequeue
	NackDiscard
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
	handler func(T) AckType,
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

	errors := make(chan error, 1)
	defer close(errors)
	go func() {
		for delivery := range dlvry {
			var data T
			if err := json.Unmarshal(delivery.Body, &data); err != nil {
				errors <- fmt.Errorf("json unmarshal: %w", err)
				return
			}
			ackType := handler(data)
			switch ackType {
			case Ack:
				if err := delivery.Ack(false); err != nil {
					errors <- fmt.Errorf("amqp delivery ack: %w", err)
					return
				}
			case NackRequeue:
				if err := delivery.Nack(false, true); err != nil {
					errors <- fmt.Errorf("amqp delivery nack requeue: %w", err)
					return
				}
			case NackDiscard:
				if err := delivery.Nack(false, false); err != nil {
					errors <- fmt.Errorf("amqp delivery nack discard: %w", err)
					return
				}
			}
		}
		errors <- nil
	}()
	go_err := <-errors
	return go_err
}
