package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "media-service/proto"
)

const serverAddr = "localhost:50051"

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	conn, err := grpc.NewClient(serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer conn.Close()

	client := pb.NewMediaServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	fmt.Println("== media processing service cli client ==")

	fmt.Println("[step 1] sending submitjob request...")
	job, err := client.SubmitJob(ctx, &pb.ProcessMediaRequest{
		ClientId:     "cli-client",
		Filename:     "input_video.mov",
		TargetFormat: pb.MediaFormat_MEDIA_FORMAT_MP4,
		QualityLevel: 80,
	})
	if err != nil {
		return fmt.Errorf("submit job: %w", err)
	}
	fmt.Printf("[success] job created:\n  - job id: %s\n  - initial state: %s\n  - submitted at: %s\n",
		job.GetJobId(), job.GetStatus(), time.Unix(job.GetCreatedAt(), 0).Format(time.DateTime))

	fmt.Println("[step 2] subscribing to server streaming: trackprogress...")
	stream, err := client.TrackProgress(ctx, &pb.GetJobStatusRequest{JobId: job.GetJobId()})
	if err != nil {
		return fmt.Errorf("track progress: %w", err)
	}

	for {
		upd, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("recv: %w", err)
		}
		fmt.Printf("  [%d%%] %s\n", upd.GetProgressPercent(), upd.GetCurrentStage())
	}

	fmt.Println("[step 3] checking final job status via getjobstatus rpc...")
	res, err := client.GetJobStatus(ctx, &pb.GetJobStatusRequest{JobId: job.GetJobId()})
	if err != nil {
		return fmt.Errorf("get job status: %w", err)
	}
	fmt.Printf("  - current status: %s\n  - progress: %d%%\n  - completed at: %s\n",
		res.GetStatus(), res.GetProgressPercent(), time.Unix(res.GetCompletedAt(), 0).Format(time.DateTime))

	fmt.Println("== processing pipeline finished successfully ==")
	return nil
}