package quickqueues

import (
	"context"
	"time"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishIsPaused(
	ctx context.Context,
	ch *amqp.Channel,
	is_paused bool,
) error {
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

func PublishGameLog(
	ctx context.Context,
	ch *amqp.Channel,
	username,
	message string,
) error {
	if err := pubsub.PublishGOB(
		ctx,
		ch,
		routing.ExchangePerilTopic,
		routing.GameLogSlug+"."+username,
		routing.GameLog{
			CurrentTime: time.Now(),
			Message:     message,
			Username:    username,
		},
	); err != nil {
		return err
	}
	return nil
}
