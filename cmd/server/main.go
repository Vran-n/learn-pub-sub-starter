package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub/quickqueues"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

const CONNECTION_URL = "amqp://guest:guest@localhost:5672/"

func main() {
	anyErrors := make(chan error, 1)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, stop, anyErrors); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, stop context.CancelFunc, anyErrors chan error) error {
	fmt.Println("Starting Peril server...")
	connection, err := amqp.Dial(CONNECTION_URL)
	if err != nil {
		return err
	}
	fmt.Println("Successfully connected!")
	onConnection(ctx, stop, anyErrors, connection)

	select {
	case <-ctx.Done():
		return shutdown(connection)
	case err := <-anyErrors:
		return err
	}
}

func onConnection(ctx context.Context, stop context.CancelFunc, anyErrors chan<- error, connection *amqp.Connection) {
	go func() {
		gamelogic.PrintServerHelp()
		channel, err := connection.Channel()
		if err != nil {
			anyErrors <- err
			return
		}
		if err := subscribes(connection); err != nil {
			anyErrors <- err
			return
		}
		if err := gameplayloop(ctx, stop, channel); err != nil {
			anyErrors <- err
			return
		}
	}()
}

func gameplayloop(ctx context.Context, stop context.CancelFunc, channel *amqp.Channel) error {
quit:
	for {
		userinputs := gamelogic.GetInput()
		if len(userinputs) == 0 {
			continue
		}
		cmd := userinputs[0]

		switch cmd {
		case "pause":
			fmt.Println("Sending pause message.")
			if err := quickqueues.PublishIsPaused(ctx, channel, true); err != nil {
				return err
			}
		case "resume":
			fmt.Println("Sending resume message.")
			if err := quickqueues.PublishIsPaused(ctx, channel, false); err != nil {
				return err
			}
		case "help":
			gamelogic.PrintServerHelp()
		case "quit":
			break quit
		default:
			fmt.Println("Unknown command!")
			gamelogic.PrintServerHelp()
		}
	}
	fmt.Println("Quitting...")
	stop()
	return nil
}

func shutdown(connection *amqp.Connection) error {
	defer connection.Close()
	fmt.Println()
	fmt.Println("Connection closed.")
	fmt.Println("Stopped Peril server...")
	return nil
}

func subscribes(connection *amqp.Connection) error {
	if err := pubsub.SubscribeGOB(
		connection,
		routing.ExchangePerilTopic,
		routing.GameLogSlug,
		routing.GameLogSlug+".*",
		pubsub.Durable,
		handlerGameLog(),
	); err != nil {
		return fmt.Errorf("subscribe game log: %w", err)
	}
	return nil
}

func handlerGameLog() func(routing.GameLog) pubsub.AckType {
	return func(gamelog routing.GameLog) pubsub.AckType {
		defer fmt.Print("> ")
		if err := gamelogic.WriteLog(gamelog); err != nil {
			return pubsub.Ack
		}
		return pubsub.Ack
	}
}
