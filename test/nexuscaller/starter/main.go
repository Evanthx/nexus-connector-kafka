// Command starter starts the test caller's workflow. For testing only.
//
//	go run ./test/nexuscaller/starter write "a message"
//	go run ./test/nexuscaller/starter write -topic orders "an order"
//
// write runs WriterWorkflow and waits for it. The starter only starts the workflow: it runs on the
// worker in test/nexuscaller/worker. Start that worker first, or the workflow waits in its task
// queue.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/test/nexuscaller"
	"go.temporal.io/sdk/client"
)

// errUsage means the command line is wrong; main prints how to use the starter.
var errUsage = errors.New("usage")

func main() {
	err := run(os.Args[1:])
	if errors.Is(err, errUsage) {
		fmt.Fprintln(os.Stderr, "usage: starter write [-topic topic] [-endpoint endpoint] <message>")
		os.Exit(2)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	if len(args) == 0 || args[0] != "write" {
		return errUsage
	}
	opts, err := nexuscaller.ClientOptions()
	if err != nil {
		return fmt.Errorf("temporal client settings: %w", err)
	}
	c, err := client.Dial(opts)
	if err != nil {
		return fmt.Errorf("create Temporal client: %w", err)
	}
	defer c.Close()
	return write(c, args[1:])
}

// write runs a WriterWorkflow that writes its one argument as a message, and waits for it.
// -topic (default customers) chooses the topic, and -endpoint (default kafka-outbound-endpoint) the
// Nexus endpoint. The workflow calls that Outbound Connector's write operation, which adds a dedupe-id header to the
// message so a consumer can drop a copy left by a retried write.
func write(c client.Client, args []string) error {
	flags := flag.NewFlagSet("write", flag.ContinueOnError)
	topic := flags.String("topic", "customers", "the topic to write to; the Outbound Connector must allow it")
	endpoint := flags.String("endpoint", nexuscaller.Endpoint, "the Nexus endpoint to write through")
	if err := flags.Parse(args); err != nil || flags.NArg() != 1 {
		return errUsage
	}
	run, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{
		// No ID: the SDK generates one, so each write is its own workflow.
		TaskQueue: nexuscaller.TaskQueue,
	}, nexuscaller.WriterWorkflow, nexuscaller.WriterInput{Endpoint: *endpoint, Topic: *topic, Message: flags.Arg(0)})
	if err != nil {
		return fmt.Errorf("start the writer: %w", err)
	}
	// Wait for the workflow's result: where Kafka wrote the message.
	var out kafkaapi.WriteOutput
	if err := run.Get(context.Background(), &out); err != nil {
		return fmt.Errorf("write failed: %w", err)
	}
	log.Printf("Wrote the message to %s partition %d offset %d through %s", *topic, out.Partition, out.Offset, *endpoint)
	return nil
}
