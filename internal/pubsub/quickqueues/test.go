package quickqueues

import (
	"context"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishJSONIsPaused(ctx context.Context, ch *amqp.Channel, is_paused bool) error {
	if err := pubsub.PublishJSON(
		ctx,
		ch,
		routing.ExchangePerilDirect,
		routing.PauseKey,
		routing.PlayingState{
			IsPaused: is_paused,
		},
	); err != nil {
		return err
	}
	return nil
}
