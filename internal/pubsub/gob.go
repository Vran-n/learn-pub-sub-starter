package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishGOB[T any](
	ctx context.Context,
	ch *amqp.Channel,
	exchange,
	key string,
	val T,
) error {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(val); err != nil {
		return fmt.Errorf("gob encode: %w", err)
	}
	if err := ch.PublishWithContext(
		ctx,
		exchange,
		key,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/gob",
			Body:        b.Bytes(),
		},
	); err != nil {
		return fmt.Errorf("amqp publish with context: %w", err)
	}
	return nil
}

func SubscribeGOB[T any](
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

	if err := channel.Qos(10, 0, false); err != nil {
		return fmt.Errorf("channel qos: %w", err)
	}

	dlvry, err := channel.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("channel consume: %w", err)
	}

	// TODO: log this
	errors := make(chan error)
	go func() {
		for delivery := range dlvry {
			var data T
			b := bytes.NewBuffer(delivery.Body)
			if err := gob.NewDecoder(b).Decode(&data); err != nil {
				errors <- fmt.Errorf("gob decode: %w", err)
				_ = delivery.Nack(false, false)
				continue
			}
			ackType := handler(data)
			switch ackType {
			case Ack:
				if err := delivery.Ack(false); err != nil {
					errors <- fmt.Errorf("amqp delivery ack: %w", err)
				}
			case NackRequeue:
				if err := delivery.Nack(false, true); err != nil {
					errors <- fmt.Errorf("amqp delivery nack requeue: %w", err)
				}
			case NackDiscard:
				if err := delivery.Nack(false, false); err != nil {
					errors <- fmt.Errorf("amqp delivery nack discard: %w", err)
				}
			}
		}
		errors <- nil
	}()
	return nil
}
