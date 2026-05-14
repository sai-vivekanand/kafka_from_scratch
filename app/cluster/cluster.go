package cluster

import (
	"bufio"
	"bytes"
	"io"
	"os"
	"sync"

	"github.com/codecrafters-io/kafka-starter-go/app/metadata"
	"github.com/codecrafters-io/kafka-starter-go/app/protocol"
	"github.com/codecrafters-io/kafka-starter-go/app/record"
)

type TopicPartition struct {
	PartitionIndex int32
	LeaderID       int32
	LeaderEpoch    int32
	Replicas       []int32
	ISR            []int32
}

type Topic struct {
	Name       string
	TopicID    protocol.UUID
	Partitions map[int32]TopicPartition
}

type Metadata struct {
	topicsByName map[string]*Topic
	topicsByID   map[protocol.UUID]*Topic
}

var (
	instance *Metadata
	once     sync.Once
)

func Get() *Metadata {
	once.Do(func() {
		instance = load()
	})
	return instance
}

func load() *Metadata {
	m := &Metadata{
		topicsByName: make(map[string]*Topic),
		topicsByID:   make(map[protocol.UUID]*Topic),
	}

	f, err := os.Open("/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log")
	if err != nil {
		return m
	}
	defer f.Close()

	r := bufio.NewReader(f)
	for {
		if _, err := r.Peek(1); err != nil {
			break
		}
		batch, err := record.ReadBatch(r)
		if err != nil {
			break
		}
		for _, rec := range batch.Records {
			if rec.ValueNull {
				continue
			}
			sub := bytes.NewReader(rec.Value)
			mr, err := metadata.ReadRecord(sub)
			if err != nil {
				continue
			}
			switch v := mr.(type) {
			case metadata.PartitionRecord:
				topic, ok := m.topicsByID[v.TopicID]
				if !ok {
					continue
				}
				topic.Partitions[v.PartitionID] = TopicPartition{
					PartitionIndex: v.PartitionID,
					LeaderID:       v.Leader,
					LeaderEpoch:    v.LeaderEpoch,
					Replicas:       v.Replicas,
					ISR:            v.ISR,
				}
			case metadata.TopicRecord:
				topic := &Topic{
					Name:       v.Name,
					TopicID:    v.TopicID,
					Partitions: make(map[int32]TopicPartition),
				}
				m.topicsByName[v.Name] = topic
				m.topicsByID[v.TopicID] = topic
			}
		}
	}
	_ = io.EOF
	return m
}

func (m *Metadata) GetByName(name string) *Topic {
	return m.topicsByName[name]
}

func (m *Metadata) GetByID(id protocol.UUID) *Topic {
	return m.topicsByID[id]
}
