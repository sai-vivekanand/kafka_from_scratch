package handlers

import (
	"fmt"
	"os"
	"sort"

	"github.com/codecrafters-io/kafka-starter-go/app/cluster"
	"github.com/codecrafters-io/kafka-starter-go/app/protocol"
	"github.com/codecrafters-io/kafka-starter-go/app/requests"
	"github.com/codecrafters-io/kafka-starter-go/app/responses"
)

func makeResponseHeader(req requests.Request) responses.Header {
	return responses.Header{CorrelationID: req.GetHeader().CorrelationID}
}

func HandleRequest(req requests.Request) (responses.Response, error) {
	switch r := req.(type) {
	case requests.ApiVersionsRequest:
		return handleApiVersions(r), nil
	case requests.DescribeTopicPartitionsRequest:
		return handleDescribeTopicPartitions(r), nil
	case requests.FetchRequest:
		return handleFetch(r), nil
	case requests.ProduceRequest:
		return handleProduce(r), nil
	default:
		return nil, fmt.Errorf("unsupported request type: %T", req)
	}
}

func handleApiVersions(req requests.ApiVersionsRequest) responses.ApiVersionsResponse {
	errorCode := protocol.ErrorNone
	if req.Header.APIVersion != 4 {
		errorCode = protocol.ErrorUnsupportedVersion
	}
	return responses.ApiVersionsResponse{
		Header:    makeResponseHeader(req),
		ErrorCode: errorCode,
		APIKeys: []responses.ApiVersion{
			{APIKey: protocol.ApiKeyApiVersions, MinVersion: 4, MaxVersion: 4},
			{APIKey: protocol.ApiKeyDescribeTopicPartitions, MinVersion: 0, MaxVersion: 0},
			{APIKey: protocol.ApiKeyFetch, MinVersion: 16, MaxVersion: 16},
			{APIKey: protocol.ApiKeyProduce, MinVersion: 11, MaxVersion: 11},
		},
		ThrottleTimeMs: 0,
	}
}

func makeResponseTopic(tr requests.TopicRequest) responses.ResponseTopic {
	topic := cluster.Get().GetByName(tr.Name)
	if topic == nil {
		return responses.ResponseTopic{
			ErrorCode:                 protocol.ErrorUnknownTopicOrPartition,
			Name:                      tr.Name,
			TopicID:                   protocol.UUID{},
			IsInternal:                false,
			Partitions:                []responses.ResponsePartition{},
			TopicAuthorizedOperations: 0,
		}
	}

	partitions := make([]responses.ResponsePartition, 0, len(topic.Partitions))
	for _, p := range topic.Partitions {
		partitions = append(partitions, responses.ResponsePartition{
			ErrorCode:               protocol.ErrorNone,
			PartitionIndex:          p.PartitionIndex,
			LeaderID:                p.LeaderID,
			LeaderEpoch:             p.LeaderEpoch,
			ReplicaNodes:            p.Replicas,
			IsrNodes:                p.ISR,
			EligibleLeaderReplicasN: true,
			LastKnownELRN:           true,
			OfflineReplicas:         []int32{},
		})
	}

	return responses.ResponseTopic{
		ErrorCode:                 protocol.ErrorNone,
		Name:                      tr.Name,
		TopicID:                   topic.TopicID,
		IsInternal:                false,
		Partitions:                partitions,
		TopicAuthorizedOperations: 0,
	}
}

func handleDescribeTopicPartitions(req requests.DescribeTopicPartitionsRequest) responses.DescribeTopicPartitionsResponse {
	respTopics := make([]responses.ResponseTopic, 0, len(req.Topics))
	for _, t := range req.Topics {
		respTopics = append(respTopics, makeResponseTopic(t))
	}
	sort.Slice(respTopics, func(i, j int) bool {
		return respTopics[i].Name < respTopics[j].Name
	})
	return responses.DescribeTopicPartitionsResponse{
		Header:         makeResponseHeader(req),
		ThrottleTimeMs: 0,
		Topics:         respTopics,
		NextCursor:     nil,
	}
}

func getRecords(topicName string, partitionIndex int32) []byte {
	path := fmt.Sprintf("/tmp/kraft-combined-logs/%s-%d/00000000000000000000.log", topicName, partitionIndex)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	return data
}

func makeFetchableTopicResponse(ft requests.FetchTopic) responses.FetchableTopicResponse {
	topic := cluster.Get().GetByID(ft.TopicID)
	if topic == nil {
		return responses.FetchableTopicResponse{
			TopicID: ft.TopicID,
			Partitions: []responses.PartitionData{
				{
					PartitionIndex:       0,
					ErrorCode:            protocol.ErrorUnknownTopicID,
					HighWatermark:        0,
					LastStableOffset:     0,
					LogStartOffset:       0,
					AbortedTransactionsN: true,
					PreferredReadReplica: 0,
					RecordsNull:          true,
				},
			},
		}
	}

	partitions := make([]responses.PartitionData, 0, len(topic.Partitions))
	for _, p := range topic.Partitions {
		records := getRecords(topic.Name, p.PartitionIndex)
		partitions = append(partitions, responses.PartitionData{
			PartitionIndex:       p.PartitionIndex,
			ErrorCode:            protocol.ErrorNone,
			HighWatermark:        0,
			LastStableOffset:     0,
			LogStartOffset:       0,
			AbortedTransactionsN: true,
			PreferredReadReplica: 0,
			Records:              records,
			RecordsNull:          records == nil,
		})
	}

	return responses.FetchableTopicResponse{
		TopicID:    ft.TopicID,
		Partitions: partitions,
	}
}

func handleFetch(req requests.FetchRequest) responses.FetchResponse {
	resps := make([]responses.FetchableTopicResponse, 0, len(req.Topics))
	for _, t := range req.Topics {
		resps = append(resps, makeFetchableTopicResponse(t))
	}
	return responses.FetchResponse{
		Header:         makeResponseHeader(req),
		ThrottleTimeMs: 0,
		ErrorCode:      protocol.ErrorNone,
		SessionID:      req.SessionID,
		Responses:      resps,
	}
}

func isValidTopicPartition(topicName string, partitionIndex int32) bool {
	topic := cluster.Get().GetByName(topicName)
	if topic == nil {
		return false
	}
	_, ok := topic.Partitions[partitionIndex]
	return ok
}

func makePartitionProduceResponse(topicName string, pd requests.PartitionProduceData) responses.PartitionProduceResponse {
	if !isValidTopicPartition(topicName, pd.Index) {
		return responses.PartitionProduceResponse{
			Index:            pd.Index,
			ErrorCode:        protocol.ErrorUnknownTopicOrPartition,
			BaseOffset:       -1,
			LogAppendTimeMs:  -1,
			LogStartOffset:   -1,
			RecordErrors:     []responses.BatchIndexAndErrorMessage{},
			ErrorMessageNull: true,
		}
	}

	if !pd.RecordsNull {
		path := fmt.Sprintf("/tmp/kraft-combined-logs/%s-%d/00000000000000000000.log", topicName, pd.Index)
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0644)
		if err == nil {
			_, _ = f.Write(pd.Records)
			f.Close()
		}
	}

	return responses.PartitionProduceResponse{
		Index:            pd.Index,
		ErrorCode:        protocol.ErrorNone,
		BaseOffset:       0,
		LogAppendTimeMs:  -1,
		LogStartOffset:   0,
		RecordErrors:     []responses.BatchIndexAndErrorMessage{},
		ErrorMessageNull: true,
	}
}

func makeTopicProduceResponse(td requests.TopicProduceData) responses.TopicProduceResponse {
	parts := make([]responses.PartitionProduceResponse, 0, len(td.PartitionData))
	for _, p := range td.PartitionData {
		parts = append(parts, makePartitionProduceResponse(td.Name, p))
	}
	return responses.TopicProduceResponse{
		Name:               td.Name,
		PartitionResponses: parts,
	}
}

func handleProduce(req requests.ProduceRequest) responses.ProduceResponse {
	resps := make([]responses.TopicProduceResponse, 0, len(req.TopicData))
	for _, t := range req.TopicData {
		resps = append(resps, makeTopicProduceResponse(t))
	}
	return responses.ProduceResponse{
		Header:         makeResponseHeader(req),
		Responses:      resps,
		ThrottleTimeMs: 0,
	}
}
