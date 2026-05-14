package metadata

import (
	"fmt"
	"io"

	"github.com/codecrafters-io/kafka-starter-go/app/protocol"
)

type Record interface {
	isMetadataRecord()
}

type FeatureLevelRecord struct {
	Name         string
	FeatureLevel int16
}

func (FeatureLevelRecord) isMetadataRecord() {}

type TopicRecord struct {
	Name    string
	TopicID protocol.UUID
}

func (TopicRecord) isMetadataRecord() {}

type PartitionRecord struct {
	PartitionID      int32
	TopicID          protocol.UUID
	Replicas         []int32
	ISR              []int32
	RemovingReplicas []int32
	AddingReplicas   []int32
	Leader           int32
	LeaderEpoch      int32
	PartitionEpoch   int32
	Directories      []protocol.UUID
}

func (PartitionRecord) isMetadataRecord() {}

func readInt32Array(r io.Reader) ([]int32, error) {
	length, _, err := protocol.ReadCompactArrayLen(r, false)
	if err != nil {
		return nil, err
	}
	out := make([]int32, 0, length)
	for i := 0; i < length; i++ {
		v, err := protocol.ReadInt32(r)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

func readUUIDArray(r io.Reader) ([]protocol.UUID, error) {
	length, _, err := protocol.ReadCompactArrayLen(r, false)
	if err != nil {
		return nil, err
	}
	out := make([]protocol.UUID, 0, length)
	for i := 0; i < length; i++ {
		v, err := protocol.ReadUUID(r)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

func ReadRecord(r io.Reader) (Record, error) {
	if _, err := protocol.ReadInt8(r); err != nil {
		return nil, err
	}
	recordType, err := protocol.ReadInt8(r)
	if err != nil {
		return nil, err
	}
	if _, err := protocol.ReadInt8(r); err != nil {
		return nil, err
	}

	switch recordType {
	case 2:
		return readTopicRecord(r)
	case 3:
		return readPartitionRecord(r)
	case 12:
		return readFeatureLevelRecord(r)
	default:
		return nil, fmt.Errorf("unknown metadata record type: %d", recordType)
	}
}

func readTopicRecord(r io.Reader) (TopicRecord, error) {
	name, _, err := protocol.ReadCompactString(r, false)
	if err != nil {
		return TopicRecord{}, err
	}
	topicID, err := protocol.ReadUUID(r)
	if err != nil {
		return TopicRecord{}, err
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return TopicRecord{}, err
	}
	return TopicRecord{Name: name, TopicID: topicID}, nil
}

func readFeatureLevelRecord(r io.Reader) (FeatureLevelRecord, error) {
	name, _, err := protocol.ReadCompactString(r, false)
	if err != nil {
		return FeatureLevelRecord{}, err
	}
	level, err := protocol.ReadInt16(r)
	if err != nil {
		return FeatureLevelRecord{}, err
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return FeatureLevelRecord{}, err
	}
	return FeatureLevelRecord{Name: name, FeatureLevel: level}, nil
}

func readPartitionRecord(r io.Reader) (PartitionRecord, error) {
	partitionID, err := protocol.ReadInt32(r)
	if err != nil {
		return PartitionRecord{}, err
	}
	topicID, err := protocol.ReadUUID(r)
	if err != nil {
		return PartitionRecord{}, err
	}
	replicas, err := readInt32Array(r)
	if err != nil {
		return PartitionRecord{}, err
	}
	isr, err := readInt32Array(r)
	if err != nil {
		return PartitionRecord{}, err
	}
	removing, err := readInt32Array(r)
	if err != nil {
		return PartitionRecord{}, err
	}
	adding, err := readInt32Array(r)
	if err != nil {
		return PartitionRecord{}, err
	}
	leader, err := protocol.ReadInt32(r)
	if err != nil {
		return PartitionRecord{}, err
	}
	leaderEpoch, err := protocol.ReadInt32(r)
	if err != nil {
		return PartitionRecord{}, err
	}
	partitionEpoch, err := protocol.ReadInt32(r)
	if err != nil {
		return PartitionRecord{}, err
	}
	directories, err := readUUIDArray(r)
	if err != nil {
		return PartitionRecord{}, err
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return PartitionRecord{}, err
	}
	return PartitionRecord{
		PartitionID:      partitionID,
		TopicID:          topicID,
		Replicas:         replicas,
		ISR:              isr,
		RemovingReplicas: removing,
		AddingReplicas:   adding,
		Leader:           leader,
		LeaderEpoch:      leaderEpoch,
		PartitionEpoch:   partitionEpoch,
		Directories:      directories,
	}, nil
}
