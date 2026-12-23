package mongo

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/RichardKnop/machinery/v2/backends/iface"
	"github.com/RichardKnop/machinery/v2/common"
	"github.com/RichardKnop/machinery/v2/config"
	"github.com/RichardKnop/machinery/v2/log"
	"github.com/RichardKnop/machinery/v2/tasks"
)

// Backend represents a MongoDB result backend
type Backend struct {
	common.Backend
	client *mongo.Client
	tc     *mongo.Collection
	gmc    *mongo.Collection
	once   sync.Once
	// Set if connecting failed, for example because of an invalid URL
	connectErr error
}

// New creates Backend instance
func New(cnf *config.Config) (iface.Backend, error) {
	backend := &Backend{
		Backend: common.NewBackend(cnf),
		once:    sync.Once{},
	}

	return backend, nil
}

// InitGroup creates and saves a group meta data object
func (b *Backend) InitGroup(groupUUID string, taskUUIDs []string) error {
	groupMeta := &tasks.GroupMeta{
		GroupUUID: groupUUID,
		TaskUUIDs: taskUUIDs,
		CreatedAt: time.Now().UTC(),
	}
	collection, err := b.groupMetasCollection()
	if err != nil {
		return err
	}

	_, err = collection.InsertOne(context.Background(), groupMeta)
	return err
}

// GroupCompleted returns true if all tasks in a group finished
func (b *Backend) GroupCompleted(groupUUID string, groupTaskCount int) (bool, error) {
	groupMeta, err := b.getGroupMeta(groupUUID)
	if err != nil {
		return false, err
	}

	taskStates, err := b.getStates(groupMeta.TaskUUIDs...)
	if err != nil {
		return false, err
	}

	var countSuccessTasks = 0
	for _, taskState := range taskStates {
		if taskState.IsCompleted() {
			countSuccessTasks++
		}
	}

	return countSuccessTasks == groupTaskCount, nil
}

// GroupTaskStates returns states of all tasks in the group
func (b *Backend) GroupTaskStates(groupUUID string, groupTaskCount int) ([]*tasks.TaskState, error) {
	groupMeta, err := b.getGroupMeta(groupUUID)
	if err != nil {
		return []*tasks.TaskState{}, err
	}

	return b.getStates(groupMeta.TaskUUIDs...)
}

// TriggerChord flags chord as triggered in the backend storage to make sure
// chord is never triggered multiple times. Returns a boolean flag to indicate
// whether the worker should trigger chord (true) or no if it has been triggered
// already (false)
func (b *Backend) TriggerChord(groupUUID string) (bool, error) {
	query := bson.M{
		"_id":             groupUUID,
		"chord_triggered": false,
	}
	change := bson.M{
		"$set": bson.M{
			"chord_triggered": true,
		},
	}

	collection, err := b.groupMetasCollection()
	if err != nil {
		return false, err
	}

	// Only one of several concurrent updates matches the query
	result, err := collection.UpdateOne(context.Background(), query, change, options.UpdateOne())
	if err != nil {
		return false, err
	}

	return result.MatchedCount == 1, nil
}

// SetStatePending updates task state to PENDING
func (b *Backend) SetStatePending(signature *tasks.Signature) error {
	update := bson.M{
		"state":      tasks.StatePending,
		"task_name":  signature.Name,
		"created_at": time.Now().UTC(),
	}
	return b.updateState(signature, update)
}

// SetStateReceived updates task state to RECEIVED
func (b *Backend) SetStateReceived(signature *tasks.Signature) error {
	update := bson.M{"state": tasks.StateReceived}
	return b.updateState(signature, update)
}

// SetStateStarted updates task state to STARTED
func (b *Backend) SetStateStarted(signature *tasks.Signature) error {
	update := bson.M{"state": tasks.StateStarted}
	return b.updateState(signature, update)
}

// SetStateRetry updates task state to RETRY
func (b *Backend) SetStateRetry(signature *tasks.Signature) error {
	update := bson.M{"state": tasks.StateRetry}
	return b.updateState(signature, update)
}

// SetStateSuccess updates task state to SUCCESS
func (b *Backend) SetStateSuccess(signature *tasks.Signature, results []*tasks.TaskResult) error {
	update := bson.M{
		"state":     tasks.StateSuccess,
		"results":   encodeResults(results),
		"delete_at": time.Now().Add(time.Duration(b.GetConfig().ResultsExpireIn) * time.Second),
	}
	return b.updateState(signature, update)
}

// jsonType is the type of stored results which are documents
const jsonType = "json"

// storedResult is how results are stored
type storedResult struct {
	Type  string      `bson:"type"`
	Value interface{} `bson:"value"`
	// Raw is the original string if the value is a document. Results stored by v2.1.0 or older
	// do not have it.
	Raw string `bson:"raw,omitempty"`
}

// encodeResults converts strings containing a JSON object to documents, so their fields can be
// used in queries
func encodeResults(results []*tasks.TaskResult) []storedResult {
	stored := make([]storedResult, len(results))
	for i, result := range results {
		stored[i] = storedResult{Type: result.Type, Value: result.Value}

		value, ok := result.Value.(string)
		if !ok {
			continue
		}
		var document bson.M
		if err := json.Unmarshal([]byte(value), &document); err == nil && document != nil {
			stored[i] = storedResult{Type: jsonType, Value: document, Raw: value}
		}
	}
	return stored
}

// decodeState reads a task state using the decode function of the driver
func decodeState(decode func(interface{}) error) (*tasks.TaskState, error) {
	state := new(tasks.TaskState)
	if err := decode(state); err != nil {
		return nil, err
	}
	var stored struct {
		Results []storedResult `bson:"results"`
	}
	if err := decode(&stored); err != nil {
		return nil, err
	}

	for i, result := range state.Results {
		if binary, ok := result.Value.(bson.Binary); ok {
			result.Value = binary.Data
		}
		if result.Type != jsonType {
			continue
		}

		result.Type, result.Value = "string", stored.Results[i].Raw
		if result.Value == "" {
			value, err := json.Marshal(stored.Results[i].Value)
			if err != nil {
				return nil, fmt.Errorf("Encode result of task %s as JSON error: %w", state.TaskUUID, err)
			}
			result.Value = string(value)
		}
	}
	return state, nil
}

// SetStateFailure updates task state to FAILURE
func (b *Backend) SetStateFailure(signature *tasks.Signature, err string) error {
	update := bson.M{
		"state":     tasks.StateFailure,
		"error":     err,
		"delete_at": time.Now().Add(time.Duration(b.GetConfig().ResultsExpireIn) * time.Second),
	}
	return b.updateState(signature, update)
}

// GetState returns the latest task state
func (b *Backend) GetState(taskUUID string) (*tasks.TaskState, error) {
	collection, err := b.tasksCollection()
	if err != nil {
		return nil, err
	}

	return decodeState(collection.FindOne(context.Background(), bson.M{"_id": taskUUID}).Decode)
}

// PurgeState deletes stored task state
func (b *Backend) PurgeState(taskUUID string) error {
	collection, err := b.tasksCollection()
	if err != nil {
		return err
	}

	_, err = collection.DeleteOne(context.Background(), bson.M{"_id": taskUUID})
	return err
}

// PurgeGroupMeta deletes stored group meta data
func (b *Backend) PurgeGroupMeta(groupUUID string) error {
	collection, err := b.groupMetasCollection()
	if err != nil {
		return err
	}

	_, err = collection.DeleteOne(context.Background(), bson.M{"_id": groupUUID})
	return err
}

// getGroupMeta retrieves group meta data, convenience function to avoid repetition
func (b *Backend) getGroupMeta(groupUUID string) (*tasks.GroupMeta, error) {
	groupMeta := &tasks.GroupMeta{}
	query := bson.M{"_id": groupUUID}

	collection, err := b.groupMetasCollection()
	if err != nil {
		return nil, err
	}

	err = collection.FindOne(context.Background(), query).Decode(groupMeta)
	if err != nil {
		return nil, err
	}
	return groupMeta, nil
}

// getStates returns multiple task states
func (b *Backend) getStates(taskUUIDs ...string) ([]*tasks.TaskState, error) {
	states := make([]*tasks.TaskState, 0, len(taskUUIDs))
	collection, err := b.tasksCollection()
	if err != nil {
		return nil, err
	}

	cur, err := collection.Find(context.Background(), bson.M{"_id": bson.M{"$in": taskUUIDs}})
	if err != nil {
		return nil, err
	}
	defer cur.Close(context.Background())

	for cur.Next(context.Background()) {
		state, err := decodeState(cur.Decode)
		if err != nil {
			return nil, err
		}
		states = append(states, state)
	}
	if err := cur.Err(); err != nil {
		return nil, err
	}
	return states, nil
}

// updateState saves current task state
func (b *Backend) updateState(signature *tasks.Signature, update bson.M) error {
	update = bson.M{"$set": update}
	collection, err := b.tasksCollection()
	if err != nil {
		return err
	}

	_, err = collection.UpdateOne(context.Background(), bson.M{"_id": signature.UUID}, update, options.UpdateOne().SetUpsert(true))
	return err
}

func (b *Backend) tasksCollection() (*mongo.Collection, error) {
	b.once.Do(func() {
		b.connectErr = b.connect()
	})

	return b.tc, b.connectErr
}

func (b *Backend) groupMetasCollection() (*mongo.Collection, error) {
	b.once.Do(func() {
		b.connectErr = b.connect()
	})

	return b.gmc, b.connectErr
}

// connect creates the underlying mgo connection if it doesn't exist
// creates required indexes for our collections
func (b *Backend) connect() error {
	client, err := b.dial()
	if err != nil {
		return err
	}
	b.client = client

	database := "machinery"

	if b.GetConfig().MongoDB != nil {
		database = b.GetConfig().MongoDB.Database
	}

	b.tc = b.client.Database(database).Collection("tasks")
	b.gmc = b.client.Database(database).Collection("group_metas")

	// Results can still be stored without the index, but they do not expire
	if err := b.createMongoIndexes(database); err != nil {
		log.Error("Failed to create MongoDB indexes", "error", err)
	}
	return nil
}

// dial connects to mongo with TLSConfig if provided
// else connects via ResultBackend uri
func (b *Backend) dial() (*mongo.Client, error) {

	if b.GetConfig().MongoDB != nil && b.GetConfig().MongoDB.Client != nil {
		return b.GetConfig().MongoDB.Client, nil
	}

	uri := b.GetConfig().ResultBackend
	if !strings.HasPrefix(uri, "mongodb://") &&
		!strings.HasPrefix(uri, "mongodb+srv://") {
		uri = fmt.Sprintf("mongodb://%s", uri)
	}

	return mongo.Connect(options.Client().ApplyURI(uri))
}

// createMongoIndexes ensures all indexes are in place
func (b *Backend) createMongoIndexes(database string) error {

	tasksCollection := b.client.Database(database).Collection("tasks")

	_, err := tasksCollection.Indexes().CreateMany(
		context.Background(), []mongo.IndexModel{
			{
				Keys:    bson.M{"delete_at": 1},
				Options: options.Index().SetExpireAfterSeconds(0),
			},
		},
	)
	if err != nil {
		return err
	}

	return err
}
