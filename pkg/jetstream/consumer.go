package jetstream

import (
	"context"
	"fmt"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/nats-io/nats.go/jetstream"
)

type ResourceInitializer func(ctx context.Context, js jetstream.JetStream, topic string) (
	jetstream.Consumer,
	error)

type StreamConfigurator func(string) jetstream.StreamConfig

// This is useful if you want a shared stream for multiple topics.
// Example: you need a job to be run on a specific worker of many
// Set the stream name to be the global subject and the topic can then be an id for the server.
type StaticStreamConfigurer struct {
	StreamName string
}

func (s StaticStreamConfigurer) Config(topic string) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:     s.StreamName,
		Subjects: []string{topic},
	}
}

func defaultStreamConfigurator(topic string) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:     topic,
		Subjects: []string{topic},
	}
}

func workQueueStreamConfigurator(topic string) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:      topic,
		Subjects:  []string{topic},
		Retention: jetstream.WorkQueuePolicy,
	}
}

type ConsumerConfigurator func(string, string) jetstream.ConsumerConfig

func defaultConsumerConfigurator(topic string, group string) jetstream.ConsumerConfig {
	if group != "" {
		return jetstream.ConsumerConfig{
			Durable:   fmt.Sprintf("watermill__%s__%s", group, topic),
			AckPolicy: jetstream.AckExplicitPolicy,
		}
	} else {
		return jetstream.ConsumerConfig{
			Name:      fmt.Sprintf("watermill__%s__%s", topic, watermill.NewShortUUID()),
			AckPolicy: jetstream.AckExplicitPolicy,
		}
	}
}

// ExistingConsumer is used to connect to a stream/consumer that already exist with the given topic name - it will not attempt creation of any broker-managed resources.
// It takes as an argument a function to transform the topic into a consumer name, passing nil will invoke the default behavior
// consumerName := fmt.Sprintf("watermill__%s", topic)
// Is this used? This effectively does the same thing as the grouped consumer
// Can remove the above callback if unnecessary
func ExistingConsumer(consumerNamer ConsumerConfigurator, group string) ResourceInitializer {
	return func(ctx context.Context, js jetstream.JetStream, topic string) (jetstream.Consumer, error) {
		streamConfig := defaultStreamConfigurator(topic)

		stream, err := js.Stream(ctx, streamConfig.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to get stream for topic %s: %w", topic, err)
		}

		if consumerNamer == nil {
			consumerNamer = defaultConsumerConfigurator
		}

		consumerName := consumerNamer(topic, group).Name

		consumer, err := stream.Consumer(ctx, consumerName)

		return consumer, err
	}
}

// GroupedConsumer builds a callback to create a consumer in the given group.
// Durable ensures it is persistent
func GroupedConsumer(groupName string) ResourceInitializer {
	return func(
		ctx context.Context,
		js jetstream.JetStream,
		topic string) (jetstream.Consumer, error) {
		return createOrUpdateConsumer(
			ctx,
			js,
			topic,
			SimpleStreamDetails{},
			jetstream.ConsumerConfig{
				Durable:   fmt.Sprintf("watermill__%s__%s", groupName, topic),
				AckPolicy: jetstream.AckExplicitPolicy,
			},
		)
	}
}

func ephemerealConsumerConfig(topic string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:           fmt.Sprintf("watermill__%s__%s", topic, watermill.NewShortUUID()),
		InactiveThreshold: 2 * time.Minute,
		AckPolicy:         jetstream.AckExplicitPolicy,
	}
}

// EphemeralConsumer builds a callback to create a consumer
// No group name ensures that it is created using Name NOT Durable and will automatically delete itself on disconnect
func EphemeralConsumer() ResourceInitializer {
	return func(
		ctx context.Context,
		js jetstream.JetStream,
		topic string,
	) (jetstream.Consumer, error) {
		return createOrUpdateConsumer(
			ctx,
			js,
			topic,
			SimpleStreamDetails{},
			ephemerealConsumerConfig(topic),
		)
	}
}

// EphemeralConsumer builds a callback to create a consumer with a static subject name
// No group name ensures that it is created using Name NOT Durable and will automatically delete itself on disconnect
func EphemeralConsumerFromFixedStream(streamName string) ResourceInitializer {
	return func(
		ctx context.Context,
		js jetstream.JetStream,
		topic string,
	) (jetstream.Consumer, error) {
		return createOrUpdateConsumer(
			ctx,
			js,
			topic,
			FixedStreamDetails{streamName},
			jetstream.ConsumerConfig{
				Durable:           fmt.Sprintf("watermill__%s__%s", topic, watermill.NewShortUUID()),
				FilterSubject:     FixedStreamDetails{streamName}.subject(topic),
				InactiveThreshold: 2 * time.Minute,
				AckPolicy:         jetstream.AckExplicitPolicy,
			},
		)
	}
}

func createOrUpdateConsumer(ctx context.Context,
	js jetstream.JetStream,
	topic string,
	streamDetails StreamDetailer,
	consumerConfig jetstream.ConsumerConfig,
) (
	jetstream.Consumer,
	error) {
	stream, err := js.Stream(ctx, streamDetails.streamName(topic))
	if err != nil {
		return nil, fmt.Errorf("failed to get stream for topic %s: %w", topic, err)
	}

	consumer, err := stream.CreateOrUpdateConsumer(ctx, consumerConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to get consumer for topic %s: %w", topic, err)
	}

	return consumer, err
}

// consume manages callback-based consumption of data from the provided JetStream consumer
func consume(ctx context.Context,
	closing chan struct{},
	consumer jetstream.Consumer,
	pullConsumeOpts []jetstream.PullConsumeOpt,
	cb handleFunc,
	deferred func(),
) (chan *message.Message, error) {
	output := make(chan *message.Message)

	// TODO: this is the closest analog to callback based subscriptions in watermill-nats/pkg/nats
	// add support for batching pull consumers using consumer.Fetch / FetchNoWait
	cc, err := consumer.Consume(func(msg jetstream.Msg) {
		cb(ctx, msg, output)
	}, pullConsumeOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to start jetstream consumer: %w", err)
	}

	go monitor(ctx, closing, output, func() {
		defer deferred()
		cc.Drain()
	})

	return output, nil
}

// monitor will watch for context / subscriber closure, close the output channel and apply any other necessary cleanup.
func monitor(ctx context.Context,
	closing chan struct{},
	output chan *message.Message,
	after func()) {
	defer after()
	select {
	case <-closing:
		//unblock
	case <-ctx.Done():
		//unblock
	}
	close(output)
}
