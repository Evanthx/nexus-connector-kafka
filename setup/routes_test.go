package setup

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

func TestParseRoutes_DefaultsAndOverrides(t *testing.T) {
	routes, err := ParseRoutes([]byte(`{
		"defaults": {"deadLetterTopic": "dlq", "operationTimeout": "2h", "service": "KafkaMessageReceiver", "operation": "receive"},
		"routes": [
			{"topic": "orders", "endpoint": "orders-receiver", "group": "orders-reader"},
			{"topic": "customers", "endpoint": "c", "operationTimeout": "3h", "group": "mine", "service": "Mine"}
		]}`))
	require.NoError(t, err)
	require.Len(t, routes, 2)

	orders := routes[0]
	require.Equal(t, "orders", orders.Topic)
	require.Equal(t, "orders-reader", orders.Group, "used as is")
	require.Equal(t, "dlq", orders.DeadLetterTopic, "from defaults")
	require.Equal(t, "KafkaMessageReceiver", orders.Service, "from defaults")
	require.Equal(t, "receive", orders.Operation, "from defaults")
	require.Equal(t, kafka.StartFromOldest, orders.StartFrom)
	require.Equal(t, 2*time.Hour, orders.OperationTimeout, "from defaults")
	require.Equal(t, FromDefaults, orders.Origin["operationTimeout"])
	require.Equal(t, FromRoute, orders.Origin["topic"])
	require.Equal(t, FromDefaults, orders.Origin["service"])
	require.Equal(t, FromDefaults, orders.Origin["operation"])
	require.NotContains(t, orders.Origin, "startFrom", "built in")

	customers := routes[1]
	require.Equal(t, 3*time.Hour, customers.OperationTimeout, "the route wins")
	require.Equal(t, FromRoute, customers.Origin["operationTimeout"])
	require.Equal(t, "mine", customers.Group, "used as is")
	require.Equal(t, "Mine", customers.Service, "the route wins")
	require.Equal(t, "receive", customers.Operation, "from defaults")
}

// An empty string in a route clears a default.
func TestParseRoutes_SyntaxErrorHasLineAndColumn(t *testing.T) {
	_, err := ParseRoutes([]byte("{\n  \"routes\": [\n    {\"topic\": \"t\",}\n  ]\n}"))
	require.EqualError(t, err, "the routes aren't valid JSON: line 3, column 19: invalid character '}' looking for beginning of object key string")

	_, err = ParseRoutes([]byte(`["not", "an", "object"]`))
	require.EqualError(t, err, "the routes must be a JSON object with defaults and routes")
}

// Strict parsing: an unknown key, at the top, in defaults or in a route, is an error; so is
// endpoint, topic or group in defaults, and a value of the wrong type. Every problem at once.
func TestParseRoutes_Strict(t *testing.T) {
	_, err := ParseRoutes([]byte(`{
		"version": 1,
		"defaults": {"endpoint": "e", "operationtimeout": "1h", "operationTimeout": 5},
		"routes": [{"topic": "t", "endpoint": "e", "deleteDeadLetters": "yes", "groupPrefix": "x", "operationTimeout": 5}]}`))
	require.EqualError(t, err, `unknown key "version": only defaults and routes are allowed`+"\n"+
		`defaults: unknown key "endpoint": set it on each route`+"\n"+
		`defaults.operationTimeout must be a duration as a string, such as "500ms" or "1h"`+"\n"+
		`defaults: unknown key "operationtimeout"`+"\n"+
		`routes[0] (t): deleteDeadLetters must be true or false`+"\n"+
		`routes[0] (t): unknown key "groupPrefix"`+"\n"+
		`routes[0] (t): operationTimeout must be a duration as a string, such as "500ms" or "1h"`)
}

// The batching, ordering and rate-limit settings are gone: a route that still sets them fails, in defaults or
// on a route, rather than being silently ignored.
func TestParseRoutes_RemovedSettingsAreUnknown(t *testing.T) {
	_, err := ParseRoutes([]byte(`{
		"defaults": {"service": "S", "operation": "op", "deleteDeadLetters": true, "batchSize": 10, "ordering": "none"},
		"routes": [{"topic": "t", "endpoint": "e", "group": "g", "batchTimeLimit": "1s", "maxInputBytes": 1000, "ordering": "partition", "maxMessagesPerMinute": 60}]}`))
	require.EqualError(t, err, `defaults: unknown key "batchSize"`+"\n"+
		`defaults: unknown key "ordering"`+"\n"+
		`routes[0] (t): unknown key "batchTimeLimit"`+"\n"+
		`routes[0] (t): unknown key "maxInputBytes"`+"\n"+
		`routes[0] (t): unknown key "maxMessagesPerMinute"`+"\n"+
		`routes[0] (t): unknown key "ordering"`)
}

func TestParseRoutes_Rules(t *testing.T) {
	for _, tc := range []struct {
		name, json, want string
	}{
		{"no routes", `{"routes": []}`, "routes is empty: list at least one route, with its topic and endpoint"},
		{"no routes key", `{}`, "routes is empty: list at least one route, with its topic and endpoint"},
		{"topic and endpoint", `{"routes": [{"group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`,
			"routes[0]: set topic: the topic to stream\nroutes[0]: set endpoint: the Nexus endpoint to deliver to"},
		{"bad topic name", `{"routes": [{"topic": "a b", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`,
			`routes[0] (a b): topic name "a b" has characters Kafka doesn't allow: use letters, digits, '.', '_' and '-'`},
		{"neither dead letters", `{"routes": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op"}]}`,
			"routes[0] (t): set deadLetterTopic, the topic undeliverable messages go to, or deleteDeadLetters to true to delete them instead"},
		{"both dead letters", `{"routes": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deadLetterTopic": "d", "deleteDeadLetters": true}]}`,
			"routes[0] (t): set deadLetterTopic or deleteDeadLetters, not both: undeliverable messages either go to that topic or are deleted"},
		{"topic twice", `{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "routes": [{"topic": "t", "endpoint": "a", "group": "g1"}, {"topic": "t", "endpoint": "b", "group": "g2"}]}`,
			"routes[1] (t): the topic is in routes[0] (t) too: each topic goes in one route"},
		{"same group", `{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "routes": [{"topic": "a", "endpoint": "e", "group": "g"}, {"topic": "b", "endpoint": "e", "group": "g"}]}`,
			`routes[1] (b): the consumer group "g" is routes[0] (a)'s too: each route needs its own group`},
		{"no group", `{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "routes": [{"topic": "a", "endpoint": "e"}, {"topic": "b", "endpoint": "e"}]}`,
			"routes[0] (a): set group: the consumer group the route joins\nroutes[1] (b): set group: the consumer group the route joins"},
		{"group in defaults", `{"defaults": {"group": "g", "deleteDeadLetters": true}, "routes": [{"topic": "a", "endpoint": "e"}]}`,
			`defaults: unknown key "group": set it on each route`},
		{"no service", `{"routes": [{"topic": "t", "endpoint": "e", "group": "g", "operation": "op", "deleteDeadLetters": true}]}`,
			"routes[0] (t): set service: the Nexus service the receiver serves, on the route or in defaults"},
		{"no operation", `{"routes": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "deleteDeadLetters": true}]}`,
			"routes[0] (t): set operation: the operation started for each message, on the route or in defaults"},
		{"dead letters to a source", `{"defaults": {"deadLetterTopic": "b", "service": "S", "operation": "op"}, "routes": [{"topic": "a", "endpoint": "e", "group": "ga"}, {"topic": "b", "endpoint": "e", "group": "gb", "deadLetterTopic": "x"}]}`,
			`routes[0] (a): deadLetterTopic "b" is the topic routes[1] (b) streams: dead letters must go to a topic no route reads`},
		{"dead letters to itself", `{"routes": [{"topic": "a", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deadLetterTopic": "a"}]}`,
			`routes[0] (a): deadLetterTopic "a" is the topic routes[0] (a) streams: dead letters must go to a topic no route reads`},
		{"operation timeout", `{"routes": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true, "operationTimeout": "0s"}]}`,
			"routes[0] (t): operationTimeout must be more than 0"},
		{"startFrom", `{"routes": [{"topic": "t", "endpoint": "e", "deleteDeadLetters": true, "startFrom": "latest"}]}`,
			`routes[0] (t): startFrom must be "oldest" or "newest", not "latest"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseRoutes([]byte(tc.json))
			require.EqualError(t, err, tc.want)
		})
	}
}

// A topic starting with _ is allowed; Kafka's internal topics are refused at startup instead.
func TestParseRoutes_UnderscoreTopic(t *testing.T) {
	routes, err := ParseRoutes([]byte(`{"routes": [{"topic": "_private", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`))
	require.NoError(t, err)
	require.Equal(t, "_private", routes[0].Topic)
}

// The example parses, its defaults list every field that can have a default, its first route only
// topic, endpoint and group, and its second every route field but deadLetterTopic.
func TestRoutesExample(t *testing.T) {
	routes, err := ParseRoutes([]byte(RoutesExample))
	require.NoError(t, err)
	require.Len(t, routes, 2)

	var ex struct {
		Defaults map[string]json.RawMessage
		Routes   []map[string]json.RawMessage
	}
	require.NoError(t, json.Unmarshal([]byte(RoutesExample), &ex))
	var all, defaultable []string
	for _, f := range RouteFields {
		all = append(all, f.Name)
		if !f.RouteOnly {
			defaultable = append(defaultable, f.Name)
		}
	}
	require.ElementsMatch(t, defaultable, slices.Collect(maps.Keys(ex.Defaults)))
	require.ElementsMatch(t, []string{"topic", "endpoint", "group"}, slices.Collect(maps.Keys(ex.Routes[0])))
	require.ElementsMatch(t, slices.DeleteFunc(all, func(n string) bool { return n == "deadLetterTopic" }),
		slices.Collect(maps.Keys(ex.Routes[1])), "every field but deadLetterTopic: it deletes dead letters")

	// The defaults section names the contract's service and operation, which have no built-in
	// default, and shows the built-in defaults of every other field.
	require.Equal(t, kafkaapi.KafkaMessageReceiver.ServiceName, routes[0].Service)
	require.Equal(t, kafkaapi.KafkaMessageReceiver.Receive.Name(), routes[0].Operation)
	builtInRoute, err := ParseRoutes([]byte(`{"routes": [{"topic": "x", "endpoint": "y", "group": "z", ` +
		`"service": "KafkaMessageReceiver", "operation": "receive", "deadLetterTopic": "dead-letters"}]}`))
	require.NoError(t, err)
	got, want := routes[0], builtInRoute[0]
	got.Topic, got.Endpoint, got.Group, got.Origin = want.Topic, want.Endpoint, want.Group, want.Origin
	require.Equal(t, want, got)
}

func TestLoadRoutes(t *testing.T) {
	const valid = `{"routes": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`

	_, _, err := LoadRoutes(settings.Map{})
	require.EqualError(t, err, "set INBOUND_CONFIG to the routes, as JSON, or INBOUND_CONFIG_FILE to a file holding them")

	path := filepath.Join(t.TempDir(), "routes.json")
	require.NoError(t, os.WriteFile(path, []byte(valid), 0o600))
	_, _, err = LoadRoutes(settings.Map{"INBOUND_CONFIG": valid, "INBOUND_CONFIG_FILE": path})
	require.EqualError(t, err, "set INBOUND_CONFIG or INBOUND_CONFIG_FILE, not both")

	routes, source, err := LoadRoutes(settings.Map{"INBOUND_CONFIG": valid})
	require.NoError(t, err)
	require.Equal(t, "INBOUND_CONFIG", source)
	require.Equal(t, "t", routes[0].Topic)

	routes, source, err = LoadRoutes(settings.Map{"INBOUND_CONFIG_FILE": path})
	require.NoError(t, err)
	require.Equal(t, "INBOUND_CONFIG_FILE ("+path+")", source)
	require.Equal(t, "t", routes[0].Topic)

	_, _, err = LoadRoutes(settings.Map{"INBOUND_CONFIG_FILE": filepath.Join(t.TempDir(), "missing.json")})
	require.ErrorContains(t, err, "INBOUND_CONFIG_FILE: read the routes:")

	// The program's Load runs the same checks, so the setup page's Test shows route errors.
	_, err = Inbound.Load(settings.Map{"KAFKA_BROKERS": "b:9092", "INBOUND_CONFIG": `{"routes": [{"topic": "t"}]}`})
	require.ErrorContains(t, err, "routes[0] (t): set endpoint")
}

// Group, service and operation have no default: they say where messages go and who shares the
// topic's partitions, so a route missing one is refused, each named, never guessed. Service and
// operation in defaults satisfy every route.
func TestParseRoutes_ReceiverAndGroupRequired(t *testing.T) {
	_, err := ParseRoutes([]byte(`{"defaults": {"deleteDeadLetters": true}, "routes": [{"topic": "t", "endpoint": "e"}]}`))
	require.EqualError(t, err, "routes[0] (t): set group: the consumer group the route joins\n"+
		"routes[0] (t): set service: the Nexus service the receiver serves, on the route or in defaults\n"+
		"routes[0] (t): set operation: the operation started for each message, on the route or in defaults")

	routes, err := ParseRoutes([]byte(`{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "routes": [
		{"topic": "a", "endpoint": "e", "group": "ga"},
		{"topic": "b", "endpoint": "e", "group": "gb"}]}`))
	require.NoError(t, err)
	for _, r := range routes {
		require.Equal(t, "S", r.Service, r.Topic)
		require.Equal(t, "op", r.Operation, r.Topic)
	}
}

// "" is the same as leaving a field out: the route takes the value from defaults, not the built-in.
func TestParseRoutes_EmptyIsUnset(t *testing.T) {
	routes, err := ParseRoutes([]byte(`{
		"defaults": {"service": "MyReceiver", "operation": "op", "operationTimeout": "2s", "deadLetterTopic": "dlq", "startFrom": ""},
		"routes": [{"topic": "t", "endpoint": "e", "group": "g", "service": "", "operationTimeout": "", "deadLetterTopic": ""}]}`))
	require.NoError(t, err)
	r := routes[0]
	require.Equal(t, "MyReceiver", r.Service)
	require.Equal(t, 2*time.Second, r.OperationTimeout)
	require.Equal(t, "dlq", r.DeadLetterTopic)
	require.Equal(t, kafka.StartFromOldest, r.StartFrom, "\"\" in defaults: the built-in")
}

// A route picks dead-lettering or deleting whatever defaults says; both on one route is an error.
func TestParseRoutes_RouteOverridesDeadLetters(t *testing.T) {
	routes, err := ParseRoutes([]byte(`{"defaults": {"deadLetterTopic": "dlq", "service": "S", "operation": "op"}, "routes": [
		{"topic": "a", "endpoint": "e", "group": "g", "deleteDeadLetters": true}]}`))
	require.NoError(t, err)
	require.Empty(t, routes[0].DeadLetterTopic)
	require.True(t, routes[0].DeleteDeadLetters)

	routes, err = ParseRoutes([]byte(`{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "routes": [
		{"topic": "a", "endpoint": "e", "group": "g", "deadLetterTopic": "dlq"}]}`))
	require.NoError(t, err)
	require.Equal(t, "dlq", routes[0].DeadLetterTopic)
	require.False(t, routes[0].DeleteDeadLetters)

	_, err = ParseRoutes([]byte(`{"defaults": {"deadLetterTopic": "dlq", "deleteDeadLetters": true}, "routes": [
		{"topic": "a", "endpoint": "e"}]}`))
	require.ErrorContains(t, err, "not both")
}

// null is the same as "" and as leaving a field out, on every kind of field.
func TestParseRoutes_NullIsUnset(t *testing.T) {
	routes, err := ParseRoutes([]byte(`{
		"defaults": {"service": "MyReceiver", "operation": "op", "operationTimeout": "7m", "deleteDeadLetters": true, "startFrom": null},
		"routes": [{"topic": "t", "endpoint": "e", "group": "g", "service": null, "operationTimeout": null, "deadLetterTopic": null, "deleteDeadLetters": null}]}`))
	require.NoError(t, err)
	r := routes[0]
	require.Equal(t, "MyReceiver", r.Service)
	require.Equal(t, 7*time.Minute, r.OperationTimeout)
	require.True(t, r.DeleteDeadLetters, "null doesn't override defaults' true")
	require.Empty(t, r.DeadLetterTopic)
	require.Equal(t, kafka.StartFromOldest, r.StartFrom)
}

// A blank endpoint, group, service or operation is refused when the routes are read, not when the
// endpoint is looked up.
func TestParseRoutes_BlankEndpointAndGroup(t *testing.T) {
	_, err := ParseRoutes([]byte(`{"defaults": {"deleteDeadLetters": true, "service": "S", "operation": "op"}, "routes": [
		{"topic": "a", "endpoint": "  ", "group": "ga"},
		{"topic": "b", "endpoint": "e", "group": " "},
		{"topic": "c", "endpoint": "e", "group": "gc", "service": " ", "operation": "\t"}]}`))
	require.EqualError(t, err, "routes[0] (a): endpoint is blank: set the Nexus endpoint to deliver to\n"+
		"routes[1] (b): group is blank: set the consumer group the route joins\n"+
		"routes[2] (c): service is blank: set the Nexus service the receiver serves, on the route or in defaults\n"+
		"routes[2] (c): operation is blank: set the operation started for each message, on the route or in defaults")
}
