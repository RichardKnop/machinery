package tasks

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/RichardKnop/machinery/v2/internal/utils"

	"github.com/google/uuid"
)

// Arg represents a single argument passed to invocation fo a task
type Arg struct {
	Name  string `bson:"name"`
	Type  string `bson:"type"`
	Value any    `bson:"value"`
}

// Headers represents the headers which should be used to direct the task
type Headers map[string]any

// Get returns the value of a header, or an empty string if it is not a string. Together with Set and
// Keys, it implements propagation.TextMapCarrier of OpenTelemetry, to continue traces in workers.
func (h Headers) Get(key string) string {
	value, _ := h[key].(string)
	return value
}

// Keys returns the names of all headers
func (h Headers) Keys() []string {
	return slices.Collect(maps.Keys(h))
}

// Set changes a header
func (h Headers) Set(key, val string) {
	h[key] = val
}

// ForeachKey calls handler for each header which is a string. Machinery does not use it any more, it
// implements opentracing.TextMapReader.
func (h Headers) ForeachKey(handler func(key, val string) error) error {
	for k, v := range h {
		// Skip any non string values
		stringValue, ok := v.(string)
		if !ok {
			continue
		}

		if err := handler(k, stringValue); err != nil {
			return err
		}
	}

	return nil
}

// Signature represents a single task invocation
type Signature struct {
	UUID           string
	Name           string
	RoutingKey     string
	ETA            *time.Time
	GroupUUID      string
	GroupTaskCount int
	Args           []Arg
	Headers        Headers
	Priority       uint8
	Immutable      bool
	RetryCount     int
	RetryTimeout   int
	OnSuccess      []*Signature
	OnError        []*Signature
	ChordCallback  *Signature
	//MessageGroupId for Broker, e.g. SQS
	BrokerMessageGroupId string
	//ReceiptHandle of SQS Message
	SQSReceiptHandle string
	// StopTaskDeletionOnError used with sqs when we want to send failed messages to dlq,
	// and don't want machinery to delete from source queue
	StopTaskDeletionOnError bool
	// IgnoreWhenTaskNotRegistered auto removes the request when there is no handeler available
	// When this is true a task with no handler will be ignored and not placed back in the queue
	IgnoreWhenTaskNotRegistered bool
	// Recoveries is how often the task was returned to the queue because its worker has crashed or
	// lost its connection. It is set by Redis workers with a lease.
	Recoveries int `json:",omitempty"`
}

// NewSignature creates a new task signature
func NewSignature(name string, args []Arg) (*Signature, error) {
	signatureID := uuid.New().String()
	return &Signature{
		UUID: fmt.Sprintf("task_%v", signatureID),
		Name: name,
		Args: args,
	}, nil
}

func CopySignatures(signatures ...*Signature) []*Signature {
	var sigs = make([]*Signature, len(signatures))
	for index, signature := range signatures {
		sigs[index] = CopySignature(signature)
	}
	return sigs
}

func CopySignature(signature *Signature) *Signature {
	var sig = new(Signature)
	_ = utils.DeepCopy(sig, signature)
	return sig
}
