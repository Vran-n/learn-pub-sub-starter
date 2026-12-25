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
