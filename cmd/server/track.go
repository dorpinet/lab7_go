package main

import (
	"log"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "media-service/proto"
)

const stepDelay = 300 * time.Millisecond

var stages = []struct {
	percent int32
	name    string
}{
	{25, "reading headers"},
	{50, "transcoding media stream"},
	{75, "optimizing size"},
	{100, "process completed successfully"},
}

func (s *server) TrackProgress(req *pb.GetJobStatusRequest, stream pb.MediaService_TrackProgressServer) error {
	id := req.GetJobId()
	if _, ok := s.getJob(id); !ok {
		return status.Errorf(codes.NotFound, "job %s not found", id)
	}

	log.Printf("[stream] client connected to track progress for jobid=%s", id)
	s.updateJob(id, func(j *job) { j.status = "PROCESSING" })

	for _, st := range stages {
		select {
		case <-stream.Context().Done():
			log.Printf("[stream] client canceled tracking for jobid=%s", id)
			return status.Error(codes.Canceled, "client canceled tracking")
		case <-time.After(stepDelay):
		}

		done := st.percent == 100
		s.updateJob(id, func(j *job) {
			j.progress = st.percent
			if done {
				j.status = "COMPLETED"
				j.completedAt = time.Now().Unix()
			}
		})

		update := &pb.ProgressUpdate{
			JobId:           id,
			CurrentStage:    st.name,
			ProgressPercent: st.percent,
			IsCompleted:     done,
		}
		if err := stream.Send(update); err != nil {
			return err
		}
		log.Printf("[stream] jobid=%s -> sent stage %q (%d%%)", id, st.name, st.percent)
	}

	log.Printf("[stream] progress tracking finished for jobid=%s", id)
	return nil
}