package canyon

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestInMemoryScheduler(t *testing.T) {
	var logs bytes.Buffer
	t.Cleanup(func() {
		t.Log("Logs\n", logs.String())
	})
	sqsClient := &inMemorySQSClient{
		visibilityTimeout: time.Second,
		logger:            slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	getQueueURLResult, err := sqsClient.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{
		QueueName: aws.String("test-queue"),
	})
	require.NoError(t, err)
	schedler := NewInMemoryScheduler(func() SQSClient {
		return sqsClient
	})
	err = schedler.RegisterSchedule(ctx, &sqs.SendMessageInput{
		QueueUrl:     getQueueURLResult.QueueUrl,
		MessageBody:  aws.String("test"),
		DelaySeconds: 1,
	})
	require.NoError(t, err)
}

func TestEventBridgeScheduler__WithAWS(t *testing.T) {
	queueName := os.Getenv("TEST_SQS_QUEUE_NAME")
	roleARN := os.Getenv("TEST_SCHEDULER_ROLE_ARN")
	if queueName == "" || roleARN == "" {
		t.Skip("TEST_SQS_QUEUE_NAME or TEST_SCHEDULER_ROLE_ARN is not set")
	}
	ctx := context.Background()
	awsCfg, err := getDefaultAWSConfig(ctx)
	require.NoError(t, err, "should load aws default config")
	identity, err := sts.NewFromConfig(awsCfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	require.NoError(t, err, "should get caller identity")

	client := scheduler.NewFromConfig(awsCfg)
	namePrefix := fmt.Sprintf("canyon-test-%s-", uuid.New().String()[:8])
	// The role is given directly, because NewEventBridgeScheduler expects
	// the caller identity to be an assumed role, as it is on Lambda.
	s := &EventBridgeScheduler{
		namePrefix: namePrefix,
		iamRoleARN: roleARN,
		client:     client,
	}
	queueURL := fmt.Sprintf("https://sqs.%s.amazonaws.com/%s/%s", awsCfg.Region, *identity.Account, queueName)
	err = s.RegisterSchedule(ctx, &sqs.SendMessageInput{
		QueueUrl:     aws.String(queueURL),
		MessageBody:  aws.String(`{"foo":"bar baz"}`),
		DelaySeconds: 3600,
	})
	require.NoError(t, err, "should register schedule")

	list, err := client.ListSchedules(ctx, &scheduler.ListSchedulesInput{
		NamePrefix: aws.String(namePrefix),
	})
	require.NoError(t, err, "should list schedules")
	require.Len(t, list.Schedules, 1, "should have 1 schedule")
	got, err := client.GetSchedule(ctx, &scheduler.GetScheduleInput{
		Name: list.Schedules[0].Name,
	})
	require.NoError(t, err, "should get schedule")
	require.True(t, strings.HasPrefix(*got.ScheduleExpression, "at("), "should be one-time schedule")
	require.Equal(t, fmt.Sprintf("arn:aws:sqs:%s:%s:%s", awsCfg.Region, *identity.Account, queueName), *got.Target.Arn, "should target the queue")
	require.Equal(t, roleARN, *got.Target.RoleArn, "should use the role")
	require.JSONEq(t, `{"foo":"bar baz"}`, *got.Target.Input, "should have message body")
}
