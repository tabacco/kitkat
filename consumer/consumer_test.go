package consumer

import (
	"bytes"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tabacco/kitkat/aggregated"
	"google.golang.org/protobuf/proto"
)

type mockKinesis struct {
	describeStreamFunc   func(*kinesis.DescribeStreamInput) (*kinesis.DescribeStreamOutput, error)
	getShardIteratorFunc func(*kinesis.GetShardIteratorInput) (*kinesis.GetShardIteratorOutput, error)
	getRecordsFunc       func(*kinesis.GetRecordsInput) (*kinesis.GetRecordsOutput, error)
}

func (k *mockKinesis) DescribeStream(_ context.Context, input *kinesis.DescribeStreamInput, _ ...func(*kinesis.Options)) (*kinesis.DescribeStreamOutput, error) {
	return k.describeStreamFunc(input)
}

func (k *mockKinesis) GetShardIterator(_ context.Context, input *kinesis.GetShardIteratorInput, _ ...func(*kinesis.Options)) (*kinesis.GetShardIteratorOutput, error) {
	return k.getShardIteratorFunc(input)
}

func (k *mockKinesis) GetRecords(_ context.Context, input *kinesis.GetRecordsInput, _ ...func(*kinesis.Options)) (*kinesis.GetRecordsOutput, error) {
	return k.getRecordsFunc(input)
}

func TestRead(t *testing.T) {
	fakeEndingSeqNum := "fake-ending-sequence-number"

	cases := []struct {
		name           string
		iterator       string
		since          string
		stream         string
		mockClient     KinesisAPI
		expectAnyError bool
	}{
		{
			name:           "cannot parse timestamp",
			iterator:       "AT_TIMESTAMP",
			since:          "invalid-timestamp",
			expectAnyError: true,
		},
		{
			name:           "AT_TIMESTAMP without since",
			iterator:       "AT_TIMESTAMP",
			expectAnyError: true,
		},
		{
			name:     "cannot read from stream",
			iterator: "LATEST",
			stream:   "test-stream",
			mockClient: &mockKinesis{
				describeStreamFunc: func(input *kinesis.DescribeStreamInput) (*kinesis.DescribeStreamOutput, error) {
					return nil, errors.New("intended unit test error")
				},
			},
			expectAnyError: true,
		},
		{
			name:     "happy path",
			iterator: "LATEST",
			stream:   "test-stream",
			mockClient: &mockKinesis{
				describeStreamFunc: func(input *kinesis.DescribeStreamInput) (*kinesis.DescribeStreamOutput, error) {
					return &kinesis.DescribeStreamOutput{
						StreamDescription: &types.StreamDescription{
							Shards: []types.Shard{
								{
									SequenceNumberRange: &types.SequenceNumberRange{
										EndingSequenceNumber: &fakeEndingSeqNum,
									},
								},
							},
						},
					}, nil
				},
			},
			expectAnyError: false,
		},
	}

	for _, test := range cases {
		c := New()
		c.Iterator = test.iterator
		c.Since = test.since
		c.Stream = test.stream
		c.Verbose = false
		c.Client = test.mockClient
		if !test.expectAnyError {
			c.errChan <- nil
		}
		err := c.Read()
		if test.expectAnyError {
			assert.Error(t, err, "test [%s] failed", test.name)
		} else {
			assert.NoError(t, err, "test [%s] failed", test.name)
		}
	}
}

func TestPrintStreamInfo(t *testing.T) {
	var buf bytes.Buffer
	c := New()
	c.Verbose = true
	c.out = &buf

	fakeStreamName := "fake-stream-name"
	fakeStreamCreationTimestamp := time.Now()
	fakeEncryptionType := types.EncryptionTypeKms
	fakeRetentionPeriodHours := int32(336)
	fakeEndingSeqNum := "fake-ending-sequence-number"

	c.printStreamInfo(&kinesis.DescribeStreamOutput{
		StreamDescription: &types.StreamDescription{
			StreamName:              &fakeStreamName,
			StreamCreationTimestamp: &fakeStreamCreationTimestamp,
			EncryptionType:          fakeEncryptionType,
			RetentionPeriodHours:    &fakeRetentionPeriodHours,
			Shards: []types.Shard{
				// 2 active shards
				{
					SequenceNumberRange: &types.SequenceNumberRange{},
				},
				{
					SequenceNumberRange: &types.SequenceNumberRange{},
				},
				// 1 closed shard
				{
					SequenceNumberRange: &types.SequenceNumberRange{
						EndingSequenceNumber: &fakeEndingSeqNum,
					},
				},
			},
		},
	})
	out := buf.String()

	assert.Regexp(t, "Stream name:.+"+fakeStreamName, out)
	assert.Regexp(t, "Created at:.+"+fakeStreamCreationTimestamp.Format(time.RFC1123), out)
	assert.Regexp(t, "Encryption:.+"+string(fakeEncryptionType), out)
	assert.Regexp(t, "Retention:.+336.+hours", out)
	assert.Regexp(t, "Active:.+2.+shards", out)
	assert.Regexp(t, "Closed:.+1.+shards", out)
}

func TestReadOneShard(t *testing.T) {
	fakeShardID := "fake-shard-id"
	fakeIterator := "fake-iterator"

	cases := []struct {
		name           string
		verbose        bool
		mockClient     KinesisAPI
		expectAnyError bool
	}{
		{
			name:    "cannot get shard iterator",
			verbose: false,
			mockClient: &mockKinesis{
				getShardIteratorFunc: func(input *kinesis.GetShardIteratorInput) (*kinesis.GetShardIteratorOutput, error) {
					return nil, errors.New("intended unit test error")
				},
			},
			expectAnyError: true,
		},
		{
			name:    "shard closed (nil iterator)",
			verbose: false,
			mockClient: &mockKinesis{
				getShardIteratorFunc: func(input *kinesis.GetShardIteratorInput) (*kinesis.GetShardIteratorOutput, error) {
					return &kinesis.GetShardIteratorOutput{}, nil
				},
			},
			expectAnyError: true,
		},
		{
			name:    "cannot get records from shard",
			verbose: false,
			mockClient: &mockKinesis{
				getShardIteratorFunc: func(input *kinesis.GetShardIteratorInput) (*kinesis.GetShardIteratorOutput, error) {
					return &kinesis.GetShardIteratorOutput{
						ShardIterator: &fakeIterator,
					}, nil
				},
				getRecordsFunc: func(input *kinesis.GetRecordsInput) (*kinesis.GetRecordsOutput, error) {
					return nil, errors.New("intended unit test error")
				},
			},
			expectAnyError: true,
		},
	}

	for _, test := range cases {
		c := New()
		c.Verbose = test.verbose
		c.Client = test.mockClient
		c.readOneShard("fake-stream", types.Shard{
			ShardId:             &fakeShardID,
			SequenceNumberRange: &types.SequenceNumberRange{},
		}, nil)
		err := <-c.errChan
		if test.expectAnyError {
			assert.Error(t, err, "test [%s] failed", test.name)
		} else {
			assert.NoError(t, err, "test [%s] failed", test.name)
		}
	}
}

func TestPrintRecords(t *testing.T) {
	fakeIterator := "fake-iterator"

	cases := []struct {
		name             string
		mockClient       KinesisAPI
		mockIsAggregated func(types.Record) bool
		mockDeaggregate  func(types.Record) []types.Record
		expectAnyError   bool
		expectedOutput   string
	}{
		{
			name: "cannot get records",
			mockClient: &mockKinesis{
				getRecordsFunc: func(input *kinesis.GetRecordsInput) (*kinesis.GetRecordsOutput, error) {
					return nil, errors.New("intended unit test error")
				},
			},
			expectAnyError: true,
		},
		{
			name: "print aggregated records",
			mockClient: &mockKinesis{
				getRecordsFunc: func(input *kinesis.GetRecordsInput) (*kinesis.GetRecordsOutput, error) {
					return &kinesis.GetRecordsOutput{
						Records: []types.Record{
							{
								Data: []byte("aggregated"),
							},
						},
					}, nil
				},
			},
			mockIsAggregated: func(record types.Record) bool {
				return true
			},
			mockDeaggregate: func(record types.Record) []types.Record {
				return []types.Record{record}
			},
			expectAnyError: false,
			expectedOutput: "aggregated\n",
		},
		{
			name: "print plain text records",
			mockClient: &mockKinesis{
				getRecordsFunc: func(input *kinesis.GetRecordsInput) (*kinesis.GetRecordsOutput, error) {
					return &kinesis.GetRecordsOutput{
						Records: []types.Record{
							{
								Data: []byte("plain text"),
							},
						},
					}, nil
				},
			},
			mockIsAggregated: func(record types.Record) bool {
				return false
			},
			expectAnyError: false,
			expectedOutput: "plain text\n",
		},
	}

	for _, test := range cases {
		c := New()
		c.Client = test.mockClient
		var buf bytes.Buffer
		c.out = &buf
		oldIsAggregated := isAggregated
		oldDeaggregate := deaggregate
		oldPrintOneRecord := printOneRecord
		defer func() {
			isAggregated = oldIsAggregated
			deaggregate = oldDeaggregate
			printOneRecord = oldPrintOneRecord
		}()
		isAggregated = test.mockIsAggregated
		deaggregate = test.mockDeaggregate
		printOneRecord = func(out io.Writer, stream string, shard types.Shard, record types.Record, compress string, verbose bool) {
			fmt.Fprintln(out, string(record.Data))
		}
		_, err := c.printRecords(&fakeIterator, "fake-stream", types.Shard{})
		if test.expectAnyError {
			assert.Error(t, err, "test [%s] failed", test.name)
		} else {
			assert.NoError(t, err, "test [%s] failed", test.name)
			assert.Equal(t, test.expectedOutput, buf.String(), "test [%s] failed", test.name)
		}
	}
}

func TestIsAggregated(t *testing.T) {
	cases := []struct {
		name     string
		input    []byte
		expected bool
	}{
		{
			name:     "not aggregated",
			input:    []byte("not aggregated"),
			expected: false,
		},
		{
			name:     "aggregated",
			input:    append(magicNumber, []byte("aggregated")...),
			expected: true,
		},
	}

	for _, test := range cases {
		actual := isAggregated(types.Record{
			Data: test.input,
		})
		assert.Equal(t, test.expected, actual, "test [%s] failed", test.name)
	}
}

func TestDeaggregate(t *testing.T) {
	key1 := "key1"
	key2 := "key2"
	input := []types.Record{
		{
			PartitionKey: &key1,
			Data:         []byte("record1"),
		},
		{
			PartitionKey: &key2,
			Data:         []byte("record2"),
		},
	}
	record, err := createAggregateRecord(input)
	require.NoError(t, err)

	deaggregated := deaggregate(record)

	assert.Equal(t, input, deaggregated)
}

func createAggregateRecord(input []types.Record) (types.Record, error) {
	var (
		keys    []string
		records []*aggregated.Record
	)
	for _, r := range input {
		keys = append(keys, *r.PartitionKey)
		keyIndex := uint64(len(keys) - 1)
		records = append(records, &aggregated.Record{
			Data:              r.Data,
			PartitionKeyIndex: &keyIndex,
		})

	}
	data, err := proto.Marshal(&aggregated.AggregatedRecord{
		PartitionKeyTable: keys,
		Records:           records,
	})
	if err != nil {
		return types.Record{}, err
	}

	md5Hash := md5.New()
	md5Hash.Write(data)
	checkSum := md5Hash.Sum(nil)
	data = append(magicNumber, data...)
	data = append(data, checkSum...)

	return types.Record{
		Data: data,
	}, nil
}

func TestPrintOneRecord(t *testing.T) {
	fakeTimestamp := time.Now()
	fakeData := []byte("something cool")
	fakeShardID := "fake-shard-id"
	fakeSequenceNumber := "fake-sequence-number"
	cases := []struct {
		name     string
		verbose  bool
		stream   string
		shard    types.Shard
		record   types.Record
		expected string
		compress string
	}{
		{
			name:    "non verbose mode",
			verbose: false,
			record: types.Record{
				ApproximateArrivalTimestamp: &fakeTimestamp,
				Data:                        fakeData,
			},
			expected: fmt.Sprintf(
				"%s %s\n",
				fakeTimestamp.Format(recordDatetimeFormat),
				string(fakeData),
			),
		},
		{
			name:    "verbose mode",
			verbose: true,
			stream:  "fake-stream",
			shard: types.Shard{
				ShardId: &fakeShardID,
			},
			record: types.Record{
				ApproximateArrivalTimestamp: &fakeTimestamp,
				SequenceNumber:              &fakeSequenceNumber,
				Data:                        fakeData,
			},
			expected: fmt.Sprintf(
				"%s %s %s %s %s\n",
				fakeTimestamp.Format(recordDatetimeFormat),
				"fake-stream",
				fakeShardID,
				fakeSequenceNumber,
				string(fakeData),
			),
		},
	}

	for _, test := range cases {
		var buf bytes.Buffer
		printOneRecord(&buf, test.stream, test.shard, test.record, test.compress, test.verbose)
		actual := buf.String()
		assert.Equal(t, test.expected, actual, "test [%s] failed", test.name)
	}
}

func TestDeaggregateMalformed(t *testing.T) {
	valid, err := createAggregateRecord([]types.Record{{PartitionKey: aws.String("k"), Data: []byte("d")}})
	require.NoError(t, err)

	badChecksum := bytes.Clone(valid.Data)
	badChecksum[len(badChecksum)-1] ^= 0xFF

	idx := uint64(5)
	badIndex, err := proto.Marshal(&aggregated.AggregatedRecord{
		PartitionKeyTable: []string{"k"},
		Records:           []*aggregated.Record{{PartitionKeyIndex: &idx, Data: []byte("d")}},
	})
	require.NoError(t, err)
	sum := md5.Sum(badIndex)
	badIndexData := append(append(append([]byte{}, magicNumber...), badIndex...), sum[:]...)

	for name, data := range map[string][]byte{
		"shorter than magic number + checksum": append(append([]byte{}, magicNumber...), 'x'),
		"checksum mismatch":                    badChecksum,
		"partition key index out of range":     badIndexData,
	} {
		record := types.Record{Data: data}
		assert.Equal(t, []types.Record{record}, deaggregate(record), name)
	}
}

func TestDescribeStreamPaginates(t *testing.T) {
	c := New()
	c.Client = &mockKinesis{
		describeStreamFunc: func(input *kinesis.DescribeStreamInput) (*kinesis.DescribeStreamOutput, error) {
			if input.ExclusiveStartShardId == nil {
				return &kinesis.DescribeStreamOutput{StreamDescription: &types.StreamDescription{
					Shards:        []types.Shard{{ShardId: aws.String("shard-1")}},
					HasMoreShards: aws.Bool(true),
				}}, nil
			}
			assert.Equal(t, "shard-1", *input.ExclusiveStartShardId)
			return &kinesis.DescribeStreamOutput{StreamDescription: &types.StreamDescription{
				Shards:        []types.Shard{{ShardId: aws.String("shard-2")}},
				HasMoreShards: aws.Bool(false),
			}}, nil
		},
	}
	out, err := c.describeStream("s")
	require.NoError(t, err)
	require.Len(t, out.StreamDescription.Shards, 2)
	assert.Equal(t, "shard-2", *out.StreamDescription.Shards[1].ShardId)
}
