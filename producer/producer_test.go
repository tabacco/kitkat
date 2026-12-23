package producer

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockKinesis struct{ inputs []*kinesis.PutRecordInput }

func (k *mockKinesis) PutRecord(_ context.Context, input *kinesis.PutRecordInput, _ ...func(*kinesis.Options)) (*kinesis.PutRecordOutput, error) {
	k.inputs = append(k.inputs, input)
	return &kinesis.PutRecordOutput{ShardId: aws.String("s"), SequenceNumber: aws.String("1")}, nil
}

func TestWriteLongLines(t *testing.T) {
	long := strings.Repeat("x", 1<<20) // well past bufio.Scanner's 64 KiB default
	client := &mockKinesis{}
	p := New()
	p.Client = client
	p.PartitionKey = "key"
	p.Source = strings.NewReader("short\n" + long + "\n")

	require.NoError(t, p.Write())
	require.Len(t, client.inputs, 2)
	assert.Equal(t, "short", string(client.inputs[0].Data))
	assert.Len(t, client.inputs[1].Data, len(long))
}
