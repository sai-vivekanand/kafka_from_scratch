package responses

import (
	"github.com/codecrafters-io/kafka-starter-go/app/protocol"
)

type Header struct {
	CorrelationID int32
}

func (h Header) Encode(version int) []byte {
	data := protocol.EncodeInt32(h.CorrelationID)
	if version == 1 {
		data = append(data, protocol.EncodeTaggedFields()...)
	}
	return data
}

type Response interface {
	Encode() []byte
}

type ApiVersion struct {
	APIKey     protocol.ApiKey
	MinVersion int16
	MaxVersion int16
}

func (a ApiVersion) Encode() []byte {
	out := a.APIKey.Encode()
	out = append(out, protocol.EncodeInt16(a.MinVersion)...)
	out = append(out, protocol.EncodeInt16(a.MaxVersion)...)
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type ApiVersionsResponse struct {
	Header         Header
	ErrorCode      protocol.ErrorCode
	APIKeys        []ApiVersion
	ThrottleTimeMs int32
}

func (r ApiVersionsResponse) Encode() []byte {
	out := r.Header.Encode(0)
	out = append(out, r.ErrorCode.Encode()...)
	out = append(out, protocol.EncodeCompactArrayLen(len(r.APIKeys), false)...)
	for _, k := range r.APIKeys {
		out = append(out, k.Encode()...)
	}
	out = append(out, protocol.EncodeInt32(r.ThrottleTimeMs)...)
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type ResponsePartition struct {
	ErrorCode               protocol.ErrorCode
	PartitionIndex          int32
	LeaderID                int32
	LeaderEpoch             int32
	ReplicaNodes            []int32
	IsrNodes                []int32
	EligibleLeaderReplicas  []int32
	EligibleLeaderReplicasN bool // null flag
	LastKnownELR            []int32
	LastKnownELRN           bool
	OfflineReplicas         []int32
}

func (p ResponsePartition) Encode() []byte {
	out := p.ErrorCode.Encode()
	out = append(out, protocol.EncodeInt32(p.PartitionIndex)...)
	out = append(out, protocol.EncodeInt32(p.LeaderID)...)
	out = append(out, protocol.EncodeInt32(p.LeaderEpoch)...)
	out = append(out, protocol.EncodeCompactArrayInt32(p.ReplicaNodes, false)...)
	out = append(out, protocol.EncodeCompactArrayInt32(p.IsrNodes, false)...)
	out = append(out, protocol.EncodeCompactArrayInt32(p.EligibleLeaderReplicas, p.EligibleLeaderReplicasN)...)
	out = append(out, protocol.EncodeCompactArrayInt32(p.LastKnownELR, p.LastKnownELRN)...)
	out = append(out, protocol.EncodeCompactArrayInt32(p.OfflineReplicas, false)...)
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type ResponseTopic struct {
	ErrorCode                 protocol.ErrorCode
	Name                      string
	NameNull                  bool
	TopicID                   protocol.UUID
	IsInternal                bool
	Partitions                []ResponsePartition
	TopicAuthorizedOperations int32
}

func (t ResponseTopic) Encode() []byte {
	out := t.ErrorCode.Encode()
	out = append(out, protocol.EncodeCompactString(t.Name, t.NameNull)...)
	out = append(out, protocol.EncodeUUID(t.TopicID)...)
	out = append(out, protocol.EncodeBoolean(t.IsInternal)...)
	out = append(out, protocol.EncodeCompactArrayLen(len(t.Partitions), false)...)
	for _, p := range t.Partitions {
		out = append(out, p.Encode()...)
	}
	out = append(out, protocol.EncodeInt32(t.TopicAuthorizedOperations)...)
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type Cursor struct {
	TopicName      string
	PartitionIndex int32
}

func (c Cursor) Encode() []byte {
	out := protocol.EncodeCompactString(c.TopicName, false)
	out = append(out, protocol.EncodeInt32(c.PartitionIndex)...)
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type DescribeTopicPartitionsResponse struct {
	Header         Header
	ThrottleTimeMs int32
	Topics         []ResponseTopic
	NextCursor     *Cursor
}

func (r DescribeTopicPartitionsResponse) Encode() []byte {
	out := r.Header.Encode(1)
	out = append(out, protocol.EncodeInt32(r.ThrottleTimeMs)...)
	out = append(out, protocol.EncodeCompactArrayLen(len(r.Topics), false)...)
	for _, t := range r.Topics {
		out = append(out, t.Encode()...)
	}
	if r.NextCursor == nil {
		out = append(out, protocol.EncodeInt8(-1)...)
	} else {
		out = append(out, protocol.EncodeInt8(1)...)
		out = append(out, r.NextCursor.Encode()...)
	}
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type AbortedTransaction struct {
	ProducerID  int64
	FirstOffset int64
}

func (a AbortedTransaction) Encode() []byte {
	out := protocol.EncodeInt64(a.ProducerID)
	out = append(out, protocol.EncodeInt64(a.FirstOffset)...)
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type PartitionData struct {
	PartitionIndex       int32
	ErrorCode            protocol.ErrorCode
	HighWatermark        int64
	LastStableOffset     int64
	LogStartOffset       int64
	AbortedTransactions  []AbortedTransaction
	AbortedTransactionsN bool
	PreferredReadReplica int32
	Records              []byte
	RecordsNull          bool
}

func (p PartitionData) Encode() []byte {
	out := protocol.EncodeInt32(p.PartitionIndex)
	out = append(out, p.ErrorCode.Encode()...)
	out = append(out, protocol.EncodeInt64(p.HighWatermark)...)
	out = append(out, protocol.EncodeInt64(p.LastStableOffset)...)
	out = append(out, protocol.EncodeInt64(p.LogStartOffset)...)
	out = append(out, protocol.EncodeCompactArrayLen(len(p.AbortedTransactions), p.AbortedTransactionsN)...)
	if !p.AbortedTransactionsN {
		for _, a := range p.AbortedTransactions {
			out = append(out, a.Encode()...)
		}
	}
	out = append(out, protocol.EncodeInt32(p.PreferredReadReplica)...)
	out = append(out, protocol.EncodeCompactBytes(p.Records, p.RecordsNull)...)
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type FetchableTopicResponse struct {
	TopicID    protocol.UUID
	Partitions []PartitionData
}

func (f FetchableTopicResponse) Encode() []byte {
	out := protocol.EncodeUUID(f.TopicID)
	out = append(out, protocol.EncodeCompactArrayLen(len(f.Partitions), false)...)
	for _, p := range f.Partitions {
		out = append(out, p.Encode()...)
	}
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type FetchResponse struct {
	Header         Header
	ThrottleTimeMs int32
	ErrorCode      protocol.ErrorCode
	SessionID      int32
	Responses      []FetchableTopicResponse
}

func (r FetchResponse) Encode() []byte {
	out := r.Header.Encode(1)
	out = append(out, protocol.EncodeInt32(r.ThrottleTimeMs)...)
	out = append(out, r.ErrorCode.Encode()...)
	out = append(out, protocol.EncodeInt32(r.SessionID)...)
	out = append(out, protocol.EncodeCompactArrayLen(len(r.Responses), false)...)
	for _, resp := range r.Responses {
		out = append(out, resp.Encode()...)
	}
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type BatchIndexAndErrorMessage struct {
	BatchIndex             int32
	BatchIndexErrorMessage string
	BatchIndexErrorNull    bool
}

func (b BatchIndexAndErrorMessage) Encode() []byte {
	out := protocol.EncodeInt32(b.BatchIndex)
	out = append(out, protocol.EncodeCompactString(b.BatchIndexErrorMessage, b.BatchIndexErrorNull)...)
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type PartitionProduceResponse struct {
	Index            int32
	ErrorCode        protocol.ErrorCode
	BaseOffset       int64
	LogAppendTimeMs  int64
	LogStartOffset   int64
	RecordErrors     []BatchIndexAndErrorMessage
	ErrorMessage     string
	ErrorMessageNull bool
}

func (p PartitionProduceResponse) Encode() []byte {
	out := protocol.EncodeInt32(p.Index)
	out = append(out, p.ErrorCode.Encode()...)
	out = append(out, protocol.EncodeInt64(p.BaseOffset)...)
	out = append(out, protocol.EncodeInt64(p.LogAppendTimeMs)...)
	out = append(out, protocol.EncodeInt64(p.LogStartOffset)...)
	out = append(out, protocol.EncodeCompactArrayLen(len(p.RecordErrors), false)...)
	for _, e := range p.RecordErrors {
		out = append(out, e.Encode()...)
	}
	out = append(out, protocol.EncodeCompactString(p.ErrorMessage, p.ErrorMessageNull)...)
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type TopicProduceResponse struct {
	Name               string
	PartitionResponses []PartitionProduceResponse
}

func (t TopicProduceResponse) Encode() []byte {
	out := protocol.EncodeCompactString(t.Name, false)
	out = append(out, protocol.EncodeCompactArrayLen(len(t.PartitionResponses), false)...)
	for _, p := range t.PartitionResponses {
		out = append(out, p.Encode()...)
	}
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}

type ProduceResponse struct {
	Header         Header
	Responses      []TopicProduceResponse
	ThrottleTimeMs int32
}

func (r ProduceResponse) Encode() []byte {
	out := r.Header.Encode(1)
	out = append(out, protocol.EncodeCompactArrayLen(len(r.Responses), false)...)
	for _, resp := range r.Responses {
		out = append(out, resp.Encode()...)
	}
	out = append(out, protocol.EncodeInt32(r.ThrottleTimeMs)...)
	out = append(out, protocol.EncodeTaggedFields()...)
	return out
}
