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
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

const CONNECTION_URL = "amqp://guest:guest@localhost:5672/"

func main() {
	anyErrors := make(chan error, 1)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, anyErrors); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, anyErrors chan error) error {
	fmt.Println("Starting Peril client...")
	connection, err := amqp.Dial(CONNECTION_URL)
	if err != nil {
		return err
	}
	fmt.Println("Successfully connected!")
	onConnection(ctx, connection, anyErrors)

	select {
	case <-ctx.Done():
		return shutdown(connection)
	case err := <-anyErrors:
		return err
	}
}

func onConnection(ctx context.Context, connection *amqp.Connection, anyErrors chan<- error) {
	go func() {
		username, err := gamelogic.ClientWelcome()
		if err != nil {
			anyErrors <- err
			return
		}

		_, _, err2 := pubsub.DeclareThenBind(
			connection,
			"peril_direct",
			"pause."+username,
			routing.PauseKey,
			"transient",
		)
		if err2 != nil {
			anyErrors <- err2
			return
		}
	}()
}

func shutdown(connection *amqp.Connection) error {
	defer connection.Close()
	fmt.Println()
	fmt.Println("Connection closed.")
	fmt.Println("Stopped Peril client...")
	return nil
}
