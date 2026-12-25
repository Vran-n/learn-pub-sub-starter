package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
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
	fmt.Println("Starting Peril client...")
	connection, err := amqp.Dial(CONNECTION_URL)
	if err != nil {
		return err
	}
	fmt.Println("Successfully connected!")
	onConnection(ctx, stop, connection, anyErrors)

	select {
	case <-ctx.Done():
		return shutdown(connection)
	case err := <-anyErrors:
		return err
	}
}

func onConnection(
	ctx context.Context,
	stop context.CancelFunc,
	connection *amqp.Connection,
	anyErrors chan<- error,
) {
	go func() {
		username, err := gamelogic.ClientWelcome()
		if err != nil {
			anyErrors <- err
			return
		}
		gamestate := gamelogic.NewGameState(username)
		if err := subscribes(ctx, connection, gamestate); err != nil {
			anyErrors <- err
			return
		}
		if err := gameplayloop(
			ctx,
			stop,
			connection,
			username,
			gamestate,
		); err != nil {
			anyErrors <- err
			return
		}
	}()
}

func gameplayloop(
	ctx context.Context,
	stop context.CancelFunc,
	connection *amqp.Connection,
	username string,
	gamestate *gamelogic.GameState,
) error {
	ch, err := connection.Channel()
	if err != nil {
		return err
	}
quit:
	for {
		userinputs := gamelogic.GetInput()
		if len(userinputs) == 0 {
			continue
		}
		cmd := userinputs[0]

		switch cmd {
		case "move":
			armyMove, err := gamestate.CommandMove(userinputs)
			if err != nil {
				fmt.Println("Cannot move unit:", err)
				break
			}
			fmt.Printf("Moved units to %v\n", armyMove.ToLocation)
			if err := pubsub.PublishJSON(ctx, ch, routing.ExchangePerilTopic,
				routing.ArmyMovesPrefix+"."+username,
				armyMove,
			); err != nil {
				fmt.Println("Cannot publish json:", err)
				break
			}
			fmt.Printf("Successfully published by %s\n", username)
		case "spawn":
			if err := gamestate.CommandSpawn(userinputs); err != nil {
				fmt.Println("Cannot spawn unit:", err)
			}
		case "status":
			gamestate.CommandStatus()
		case "spam":
			amt, err := strconv.Atoi(userinputs[1])
			if err != nil {
				fmt.Println("Unknown number:", err)
				break
			}
			for range amt {
				log := gamelogic.GetMaliciousLog()
				if err := quickqueues.PublishGameLog(ctx, ch, username,
					log,
				); err != nil {
					fmt.Println("Cannot publish json:", err)
					break
				}
			}
		case "help":
			gamelogic.PrintClientHelp()
		case "quit":
			gamelogic.PrintQuit()
			break quit
		default:
			fmt.Println("Unknown command!")
			gamelogic.PrintClientHelp()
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
	fmt.Println("Stopped Peril client...")
	return nil
}

func subscribes(
	ctx context.Context,
	connection *amqp.Connection,
	gamestate *gamelogic.GameState,
) error {
	username := gamestate.GetUsername()
	ch, err := connection.Channel()
	if err != nil {
		return fmt.Errorf("open new channel: %w", err)
	}
	// pause
	if err := pubsub.SubscribeJSON(
		connection,
		routing.ExchangePerilDirect,
		"pause."+username,
		routing.PauseKey,
		pubsub.Transient,
		handlerPause(gamestate),
	); err != nil {
		return fmt.Errorf("subscribe pause: %w", err)
	}
	// moves
	if err := pubsub.SubscribeJSON(
		connection,
		routing.ExchangePerilTopic,
		"army_moves."+username,
		"army_moves.*",
		pubsub.Transient,
		handlerMove(ctx, ch, gamestate),
	); err != nil {
		return fmt.Errorf("subscribe army moves: %w", err)
	}
	// war
	if err := pubsub.SubscribeJSON(
		connection,
		routing.ExchangePerilTopic,
		"war",
		"war.*",
		pubsub.Durable,
		handlerWar(ctx, ch, gamestate),
	); err != nil {
		return fmt.Errorf("subscribe war: %w", err)
	}
	return nil
}

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.AckType {
	return func(ps routing.PlayingState) pubsub.AckType {
		defer fmt.Print("> ")
		gs.HandlePause(ps)
		return pubsub.Ack
	}
}

func handlerMove(ctx context.Context, ch *amqp.Channel, gs *gamelogic.GameState) func(gamelogic.ArmyMove) pubsub.AckType {
	return func(move gamelogic.ArmyMove) pubsub.AckType {
		defer fmt.Print("> ")
		outcome := gs.HandleMove(move)
		switch outcome {
		case gamelogic.MoveOutComeSafe:
			return pubsub.Ack
		case gamelogic.MoveOutcomeMakeWar:
			if err := pubsub.PublishJSON(
				ctx,
				ch,
				routing.ExchangePerilTopic,
				routing.WarRecognitionsPrefix+"."+move.Player.Username,
				gamelogic.RecognitionOfWar{
					Attacker: move.Player,
					Defender: gs.GetPlayerSnap(),
				},
			); err != nil {
				fmt.Printf("publish recognition of war: %s\n", err)
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		case gamelogic.MoveOutcomeSamePlayer:
			return pubsub.NackDiscard
		default:
			fmt.Println("what the fuck")
			return pubsub.NackDiscard
		}
	}
}

func handlerWar(ctx context.Context, ch *amqp.Channel, gs *gamelogic.GameState) func(gamelogic.RecognitionOfWar) pubsub.AckType {
	return func(rw gamelogic.RecognitionOfWar) pubsub.AckType {
		defer fmt.Print("> ")
		outcome, winner, loser := gs.HandleWar(rw)
		switch outcome {
		case gamelogic.WarOutcomeOpponentWon:
			if err := quickqueues.PublishGameLog(ctx, ch, gs.GetUsername(),
				fmt.Sprintf("%s won a war against %s\n", winner, loser),
			); err != nil {
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		case gamelogic.WarOutcomeYouWon:
			if err := quickqueues.PublishGameLog(ctx, ch, gs.GetUsername(),
				fmt.Sprintf("%s won a war against %s\n", winner, loser),
			); err != nil {
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		case gamelogic.WarOutcomeDraw:
			if err := quickqueues.PublishGameLog(ctx, ch, gs.GetUsername(),
				fmt.Sprintf("A war between %s and %s resulted in a draw\n", winner, loser),
			); err != nil {
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.NackRequeue
		case gamelogic.WarOutcomeNoUnits:
			return pubsub.NackDiscard
		default:
			fmt.Println("what the fuck x2")
			return pubsub.NackDiscard
		}
	}
}
