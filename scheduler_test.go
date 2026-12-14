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

	"github.com/Songmu/flextime"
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

type mockEventBridgeSchedulerClient struct {
	inputs []*scheduler.CreateScheduleInput
}

func (c *mockEventBridgeSchedulerClient) CreateSchedule(_ context.Context, params *scheduler.CreateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error) {
	c.inputs = append(c.inputs, params)
	return &scheduler.CreateScheduleOutput{
		ScheduleArn: aws.String("arn:aws:scheduler:us-east-1:123456789012:schedule/default/" + *params.Name),
	}, nil
}

func TestEventBridgeScheduler__SetIAMRoleARN(t *testing.T) {
	s := &EventBridgeScheduler{}
	require.NoError(t, s.SetIAMRoleARN("arn:aws:iam::123456789012:role/canyon"), "should accept a role arn")
	require.NoError(t, s.SetIAMRoleARN("arn:aws:iam::123456789012:role/service-role/canyon"), "should accept a role arn with path")
	require.Error(t, s.SetIAMRoleARN("arn:aws:iam::123456789012:user/canyon"), "should reject a user arn")
	require.Error(t, s.SetIAMRoleARN("arn:aws:sts::123456789012:assumed-role/canyon/session"), "should reject an sts arn")
	require.Error(t, s.SetIAMRoleARN("canyon"), "should reject a non arn")
}

func TestEventBridgeScheduler__RegisterSchedule(t *testing.T) {
	restore := flextime.Fix(time.Date(2026, 12, 14, 9, 0, 0, 0, time.FixedZone("Local", 9*60*60)))
	t.Cleanup(restore)
	defaultAWSConfigMu.Lock()
	orig := defaultAWSConfig
	defaultAWSConfigMu.Unlock()
	SetDefaultAWSConfig(&aws.Config{Region: "us-east-1"})
	t.Cleanup(func() { SetDefaultAWSConfig(orig) })

	client := &mockEventBridgeSchedulerClient{}
	s := &EventBridgeScheduler{namePrefix: "canyon-"}
	require.NoError(t, s.SetIAMRoleARN("arn:aws:iam::123456789012:role/canyon"))
	s.SetAPIClient(client)

	err := s.RegisterSchedule(context.Background(), &sqs.SendMessageInput{
		QueueUrl:     aws.String("https://sqs.ap-northeast-1.amazonaws.com/123456789012/test-queue"),
		MessageBody:  aws.String(`{"foo":"bar"}`),
		DelaySeconds: 60,
	})
	require.NoError(t, err)
	err = s.RegisterSchedule(context.Background(), &sqs.SendMessageInput{
		QueueUrl:     aws.String("https://127.0.0.1:9297/000000000000/test-queue"),
		MessageBody:  aws.String(`{"foo":"bar"}`),
		DelaySeconds: 60,
	})
	require.NoError(t, err)
	require.Len(t, client.inputs, 2)

	require.Equal(t, "arn:aws:sqs:ap-northeast-1:123456789012:test-queue", *client.inputs[0].Target.Arn, "should take the region from the queue url")
	require.Equal(t, "arn:aws:sqs:us-east-1:000000000000:test-queue", *client.inputs[1].Target.Arn, "should take the region from the aws config")
	for _, input := range client.inputs {
		require.Equal(t, "arn:aws:iam::123456789012:role/canyon", *input.Target.RoleArn)
		// 09:00 in the "Local" zone (+09:00) is 00:00 UTC; +60s
		require.Equal(t, "UTC", *input.ScheduleExpressionTimezone, "should not send the Local time zone")
		require.Equal(t, "at(2026-12-14T00:01:00)", *input.ScheduleExpression)
	}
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
	getQueueURL, err := sqs.NewFromConfig(awsCfg).GetQueueUrl(ctx, &sqs.GetQueueUrlInput{
		QueueName: aws.String(queueName),
	})
	require.NoError(t, err, "should get queue url")

	client := scheduler.NewFromConfig(awsCfg)
	namePrefix := fmt.Sprintf("canyon-test-%s-", uuid.New().String()[:8])
	// The role is set directly, because NewEventBridgeScheduler expects
	// the caller identity to be an assumed role, as it is on Lambda.
	s := &EventBridgeScheduler{namePrefix: namePrefix}
	require.NoError(t, s.SetIAMRoleARN(roleARN), "should set iam role arn")
	s.SetAPIClient(client)
	err = s.RegisterSchedule(ctx, &sqs.SendMessageInput{
		QueueUrl:     getQueueURL.QueueUrl,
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
