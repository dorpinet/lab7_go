package main

import (
	"context"
	"log"
	"net"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "media-service/proto"
)

const addr = ":50051"

type job struct {
	id          string
	filename    string
	format      pb.MediaFormat
	status      string
	progress    int32
	createdAt   int64
	completedAt int64
}

type server struct {
	pb.UnimplementedMediaServiceServer
	mu   sync.RWMutex
	jobs map[string]*job
}

func newServer() *server {
	return &server{jobs: make(map[string]*job)}
}

func (s *server) getJob(id string) (job, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	j, ok := s.jobs[id]
	if !ok {
		return job{}, false
	}
	return *j, true
}

func (s *server) updateJob(id string, fn func(*job)) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if j, ok := s.jobs[id]; ok {
		fn(j)
	}
}

func (s *server) SubmitJob(_ context.Context, req *pb.ProcessMediaRequest) (*pb.JobResponse, error) {
	if req.GetClientId() == "" || req.GetFilename() == "" {
		return nil, status.Error(codes.InvalidArgument, "client_id and filename are required")
	}
	if req.GetTargetFormat() == pb.MediaFormat_MEDIA_FORMAT_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "target_format is required")
	}
	if q := req.GetQualityLevel(); q < 1 || q > 100 {
		return nil, status.Error(codes.InvalidArgument, "quality_level must be between 1 and 100")
	}

	j := &job{
		id:        uuid.NewString(),
		filename:  req.GetFilename(),
		format:    req.GetTargetFormat(),
		status:    "QUEUED",
		createdAt: time.Now().Unix(),
	}

	s.mu.Lock()
	s.jobs[j.id] = j
	s.mu.Unlock()

	log.Printf("[storage] job registered: id=%s filename=%s format=%s status=%s", j.id, j.filename, j.format, j.status)

	return &pb.JobResponse{
		JobId:     j.id,
		Status:    j.status,
		CreatedAt: j.createdAt,
	}, nil
}

func (s *server) GetJobStatus(_ context.Context, req *pb.GetJobStatusRequest) (*pb.JobStatusResponse, error) {
	j, ok := s.getJob(req.GetJobId())
	if !ok {
		return nil, status.Errorf(codes.NotFound, "job %s not found", req.GetJobId())
	}

	return &pb.JobStatusResponse{
		JobId:           j.id,
		Status:          j.status,
		ProgressPercent: j.progress,
		CompletedAt:     j.completedAt,
	}, nil
}

func main() {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterMediaServiceServer(grpcServer, newServer())

	log.Printf("[server] starting media processing grpc service on %s...", addr)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}