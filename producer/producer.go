package producer

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
)

// KinesisAPI is the subset of the kinesis client used by Producer.
type KinesisAPI interface {
	PutRecord(context.Context, *kinesis.PutRecordInput, ...func(*kinesis.Options)) (*kinesis.PutRecordOutput, error)
}

type Producer struct {
	Stream       string
	Region       string
	Aggregated   bool
	Verbose      bool
	PartitionKey string

	Client KinesisAPI
	Source io.Reader
}

func New() *Producer {
	return new(Producer)
}

func (p *Producer) Write() error {
	scanner := bufio.NewScanner(p.Source)
	// The default 64 KiB line limit is well below the Kinesis record size limit.
	scanner.Buffer(nil, 10<<20)
	for scanner.Scan() {
		p.write(scanner.Text())
	}
	return scanner.Err()
}

func (p *Producer) write(message string) {
	out, err := p.Client.PutRecord(context.TODO(), &kinesis.PutRecordInput{
		Data:         []byte(message),
		StreamName:   aws.String(p.Stream),
		PartitionKey: aws.String(p.partitionKey()),
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "ERROR:", err)
		return
	}
	if p.Verbose {
		fmt.Println(aws.ToString(out.ShardId), aws.ToString(out.SequenceNumber))
		fmt.Println("---")
	}

}

func (p *Producer) partitionKey() string {
	if p.PartitionKey != "" {
		return p.PartitionKey
	}
	key, err := randomHex(16)
	if err != nil {
		return "deadbeef"
	}
	return key
}

func randomHex(n int) (string, error) {
	bytes := make([]byte, n)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}
