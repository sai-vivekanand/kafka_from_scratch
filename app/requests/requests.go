package requests

import (
	"io"

	"github.com/codecrafters-io/kafka-starter-go/app/protocol"
)

type Header struct {
	APIKey        protocol.ApiKey
	APIVersion    int16
	CorrelationID int32
	ClientID      string
	ClientIDNull  bool
}

func ReadHeader(r io.Reader) (Header, error) {
	apiKey, err := protocol.ReadApiKey(r)
	if err != nil {
		return Header{}, err
	}
	apiVersion, err := protocol.ReadInt16(r)
	if err != nil {
		return Header{}, err
	}
	correlationID, err := protocol.ReadInt32(r)
	if err != nil {
		return Header{}, err
	}
	clientID, clientIDNull, err := protocol.ReadString(r, true)
	if err != nil {
		return Header{}, err
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return Header{}, err
	}
	return Header{
		APIKey:        apiKey,
		APIVersion:    apiVersion,
		CorrelationID: correlationID,
		ClientID:      clientID,
		ClientIDNull:  clientIDNull,
	}, nil
}

type Request interface {
	GetHeader() Header
}

type ApiVersionsRequest struct {
	Header                Header
	ClientSoftwareName    string
	ClientSoftwareVersion string
}

func (r ApiVersionsRequest) GetHeader() Header { return r.Header }

func readApiVersionsRequest(r io.Reader, header Header) (ApiVersionsRequest, error) {
	name, _, err := protocol.ReadCompactString(r, false)
	if err != nil {
		return ApiVersionsRequest{}, err
	}
	version, _, err := protocol.ReadCompactString(r, false)
	if err != nil {
		return ApiVersionsRequest{}, err
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return ApiVersionsRequest{}, err
	}
	return ApiVersionsRequest{
		Header:                header,
		ClientSoftwareName:    name,
		ClientSoftwareVersion: version,
	}, nil
}

type TopicRequest struct {
	Name string
}

func readTopicRequest(r io.Reader) (TopicRequest, error) {
	name, _, err := protocol.ReadCompactString(r, false)
	if err != nil {
		return TopicRequest{}, err
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return TopicRequest{}, err
	}
	return TopicRequest{Name: name}, nil
}

type Cursor struct {
	TopicName      string
	PartitionIndex int32
}

func readCursor(r io.Reader) (Cursor, error) {
	name, _, err := protocol.ReadCompactString(r, false)
	if err != nil {
		return Cursor{}, err
	}
	idx, err := protocol.ReadInt32(r)
	if err != nil {
		return Cursor{}, err
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return Cursor{}, err
	}
	return Cursor{TopicName: name, PartitionIndex: idx}, nil
}

type DescribeTopicPartitionsRequest struct {
	Header                 Header
	Topics                 []TopicRequest
	ResponsePartitionLimit int32
	Cursor                 *Cursor
}

func (r DescribeTopicPartitionsRequest) GetHeader() Header { return r.Header }

func readDescribeTopicPartitionsRequest(r io.Reader, header Header) (DescribeTopicPartitionsRequest, error) {
	length, _, err := protocol.ReadCompactArrayLen(r, false)
	if err != nil {
		return DescribeTopicPartitionsRequest{}, err
	}
	topics := make([]TopicRequest, 0, length)
	for i := 0; i < length; i++ {
		t, err := readTopicRequest(r)
		if err != nil {
			return DescribeTopicPartitionsRequest{}, err
		}
		topics = append(topics, t)
	}
	limit, err := protocol.ReadInt32(r)
	if err != nil {
		return DescribeTopicPartitionsRequest{}, err
	}
	cursorFlag, err := protocol.ReadInt8(r)
	if err != nil {
		return DescribeTopicPartitionsRequest{}, err
	}
	var cursor *Cursor
	if cursorFlag >= 0 {
		c, err := readCursor(r)
		if err != nil {
			return DescribeTopicPartitionsRequest{}, err
		}
		cursor = &c
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return DescribeTopicPartitionsRequest{}, err
	}
	return DescribeTopicPartitionsRequest{
		Header:                 header,
		Topics:                 topics,
		ResponsePartitionLimit: limit,
		Cursor:                 cursor,
	}, nil
}

type FetchPartition struct {
	Partition          int32
	CurrentLeaderEpoch int32
	FetchOffset        int64
	LastFetchedEpoch   int32
	LogStartOffset     int64
	PartitionMaxBytes  int32
}

func readFetchPartition(r io.Reader) (FetchPartition, error) {
	p := FetchPartition{}
	var err error
	if p.Partition, err = protocol.ReadInt32(r); err != nil {
		return p, err
	}
	if p.CurrentLeaderEpoch, err = protocol.ReadInt32(r); err != nil {
		return p, err
	}
	if p.FetchOffset, err = protocol.ReadInt64(r); err != nil {
		return p, err
	}
	if p.LastFetchedEpoch, err = protocol.ReadInt32(r); err != nil {
		return p, err
	}
	if p.LogStartOffset, err = protocol.ReadInt64(r); err != nil {
		return p, err
	}
	if p.PartitionMaxBytes, err = protocol.ReadInt32(r); err != nil {
		return p, err
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return p, err
	}
	return p, nil
}

type FetchTopic struct {
	TopicID    protocol.UUID
	Partitions []FetchPartition
}

func readFetchTopic(r io.Reader) (FetchTopic, error) {
	topicID, err := protocol.ReadUUID(r)
	if err != nil {
		return FetchTopic{}, err
	}
	length, _, err := protocol.ReadCompactArrayLen(r, false)
	if err != nil {
		return FetchTopic{}, err
	}
	partitions := make([]FetchPartition, 0, length)
	for i := 0; i < length; i++ {
		p, err := readFetchPartition(r)
		if err != nil {
			return FetchTopic{}, err
		}
		partitions = append(partitions, p)
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return FetchTopic{}, err
	}
	return FetchTopic{TopicID: topicID, Partitions: partitions}, nil
}

type ForgottenTopic struct {
	TopicID    protocol.UUID
	Partitions []int32
}

func readForgottenTopic(r io.Reader) (ForgottenTopic, error) {
	topicID, err := protocol.ReadUUID(r)
	if err != nil {
		return ForgottenTopic{}, err
	}
	length, _, err := protocol.ReadCompactArrayLen(r, false)
	if err != nil {
		return ForgottenTopic{}, err
	}
	partitions := make([]int32, 0, length)
	for i := 0; i < length; i++ {
		v, err := protocol.ReadInt32(r)
		if err != nil {
			return ForgottenTopic{}, err
		}
		partitions = append(partitions, v)
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return ForgottenTopic{}, err
	}
	return ForgottenTopic{TopicID: topicID, Partitions: partitions}, nil
}

type FetchRequest struct {
	Header             Header
	MaxWaitMs          int32
	MinBytes           int32
	MaxBytes           int32
	IsolationLevel     int8
	SessionID          int32
	SessionEpoch       int32
	Topics             []FetchTopic
	ForgottenTopicData []ForgottenTopic
	RackID             string
}

func (r FetchRequest) GetHeader() Header { return r.Header }

func readFetchRequest(r io.Reader, header Header) (FetchRequest, error) {
	req := FetchRequest{Header: header}
	var err error
	if req.MaxWaitMs, err = protocol.ReadInt32(r); err != nil {
		return req, err
	}
	if req.MinBytes, err = protocol.ReadInt32(r); err != nil {
		return req, err
	}
	if req.MaxBytes, err = protocol.ReadInt32(r); err != nil {
		return req, err
	}
	if req.IsolationLevel, err = protocol.ReadInt8(r); err != nil {
		return req, err
	}
	if req.SessionID, err = protocol.ReadInt32(r); err != nil {
		return req, err
	}
	if req.SessionEpoch, err = protocol.ReadInt32(r); err != nil {
		return req, err
	}
	topicsLen, _, err := protocol.ReadCompactArrayLen(r, false)
	if err != nil {
		return req, err
	}
	req.Topics = make([]FetchTopic, 0, topicsLen)
	for i := 0; i < topicsLen; i++ {
		t, err := readFetchTopic(r)
		if err != nil {
			return req, err
		}
		req.Topics = append(req.Topics, t)
	}
	forgottenLen, _, err := protocol.ReadCompactArrayLen(r, false)
	if err != nil {
		return req, err
	}
	req.ForgottenTopicData = make([]ForgottenTopic, 0, forgottenLen)
	for i := 0; i < forgottenLen; i++ {
		f, err := readForgottenTopic(r)
		if err != nil {
			return req, err
		}
		req.ForgottenTopicData = append(req.ForgottenTopicData, f)
	}
	if req.RackID, _, err = protocol.ReadCompactString(r, false); err != nil {
		return req, err
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return req, err
	}
	return req, nil
}

type PartitionProduceData struct {
	Index       int32
	Records     []byte
	RecordsNull bool
}

func readPartitionProduceData(r io.Reader) (PartitionProduceData, error) {
	idx, err := protocol.ReadInt32(r)
	if err != nil {
		return PartitionProduceData{}, err
	}
	records, isNull, err := protocol.ReadCompactBytes(r, true)
	if err != nil {
		return PartitionProduceData{}, err
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return PartitionProduceData{}, err
	}
	return PartitionProduceData{Index: idx, Records: records, RecordsNull: isNull}, nil
}

type TopicProduceData struct {
	Name          string
	PartitionData []PartitionProduceData
}

func readTopicProduceData(r io.Reader) (TopicProduceData, error) {
	name, _, err := protocol.ReadCompactString(r, false)
	if err != nil {
		return TopicProduceData{}, err
	}
	length, _, err := protocol.ReadCompactArrayLen(r, false)
	if err != nil {
		return TopicProduceData{}, err
	}
	parts := make([]PartitionProduceData, 0, length)
	for i := 0; i < length; i++ {
		p, err := readPartitionProduceData(r)
		if err != nil {
			return TopicProduceData{}, err
		}
		parts = append(parts, p)
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return TopicProduceData{}, err
	}
	return TopicProduceData{Name: name, PartitionData: parts}, nil
}

type ProduceRequest struct {
	Header              Header
	TransactionalID     string
	TransactionalIDNull bool
	Acks                int16
	TimeoutMs           int32
	TopicData           []TopicProduceData
}

func (r ProduceRequest) GetHeader() Header { return r.Header }

func readProduceRequest(r io.Reader, header Header) (ProduceRequest, error) {
	req := ProduceRequest{Header: header}
	var err error
	if req.TransactionalID, req.TransactionalIDNull, err = protocol.ReadCompactString(r, true); err != nil {
		return req, err
	}
	if req.Acks, err = protocol.ReadInt16(r); err != nil {
		return req, err
	}
	if req.TimeoutMs, err = protocol.ReadInt32(r); err != nil {
		return req, err
	}
	length, _, err := protocol.ReadCompactArrayLen(r, false)
	if err != nil {
		return req, err
	}
	req.TopicData = make([]TopicProduceData, 0, length)
	for i := 0; i < length; i++ {
		t, err := readTopicProduceData(r)
		if err != nil {
			return req, err
		}
		req.TopicData = append(req.TopicData, t)
	}
	if err := protocol.ReadTaggedFields(r); err != nil {
		return req, err
	}
	return req, nil
}

func ReadRequest(r io.Reader) (Request, error) {
	header, err := ReadHeader(r)
	if err != nil {
		return nil, err
	}
	switch header.APIKey {
	case protocol.ApiKeyApiVersions:
		return readApiVersionsRequest(r, header)
	case protocol.ApiKeyDescribeTopicPartitions:
		return readDescribeTopicPartitionsRequest(r, header)
	case protocol.ApiKeyFetch:
		return readFetchRequest(r, header)
	case protocol.ApiKeyProduce:
		return readProduceRequest(r, header)
	default:
		// Return a request with just the header for unknown API keys; handler will surface an error.
		return ApiVersionsRequest{Header: header}, nil
	}
}
