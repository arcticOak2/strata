package worker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	pb "github.com/arcticOak2/strata/gen/datactl"
	"github.com/arcticOak2/strata/coordinator"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// ControlServer is the gRPC control plane server running on worker nodes.
type ControlServer struct {
	pb.UnimplementedDataControlServer
	mgr  *StratumManager
	addr string
	srv  *grpc.Server
}

func NewControlServer(addr string, mgr *StratumManager) *ControlServer {
	return &ControlServer{mgr: mgr, addr: addr}
}

// Start binds the TCP listener and begins serving in a background goroutine.
func (cs *ControlServer) Start() error {
	ln, err := net.Listen("tcp", cs.addr)
	if err != nil {
		return err
	}
	cs.srv = grpc.NewServer()
	pb.RegisterDataControlServer(cs.srv, cs)
	go cs.srv.Serve(ln) //nolint:errcheck
	return nil
}

func (cs *ControlServer) Stop() {
	if cs.srv != nil {
		cs.srv.GracefulStop()
	}
}

func (cs *ControlServer) Bootstrap(ctx context.Context, req *pb.BootstrapRequest) (*pb.BootstrapResponse, error) {
	voters := make([]DataVoter, len(req.Voters))
	for i, v := range req.Voters {
		voters[i] = DataVoter{ID: v.Id, RaftAddr: v.RaftAddr}
	}
	alreadyBootstrapped, err := cs.mgr.Bootstrap(int32(req.PartitionId), int32(req.GlobalId), voters, req.RaftBind)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	return &pb.BootstrapResponse{AlreadyBootstrapped: alreadyBootstrapped}, nil
}

func (cs *ControlServer) RemoveVoter(ctx context.Context, req *pb.RemoveVoterRequest) (*pb.RemoveVoterResponse, error) {
	if err := cs.mgr.removeVoter(int32(req.GlobalId), req.NodeId); err != nil {
		if errors.Is(err, coordinator.ErrNotLeader) {
			return nil, status.Errorf(codes.FailedPrecondition, "%v", err)
		}
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	return &pb.RemoveVoterResponse{}, nil
}

func (cs *ControlServer) AddVoter(ctx context.Context, req *pb.AddVoterRequest) (*pb.AddVoterResponse, error) {
	if err := cs.mgr.addVoter(int32(req.GlobalId), req.NodeId, req.RaftAddr); err != nil {
		if errors.Is(err, coordinator.ErrNotLeader) {
			return nil, status.Errorf(codes.FailedPrecondition, "%v", err)
		}
		return nil, status.Errorf(codes.Internal, "%v", err)
	}
	return &pb.AddVoterResponse{}, nil
}

func CallBootstrap(ctrlAddr string, partitionID, globalID int32, raftBind string, voters []DataVoter) error {
	conn, err := grpc.NewClient(ctrlAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	pbVoters := make([]*pb.Voter, len(voters))
	for i, v := range voters {
		pbVoters[i] = &pb.Voter{Id: v.ID, RaftAddr: v.RaftAddr}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = pb.NewDataControlClient(conn).Bootstrap(ctx, &pb.BootstrapRequest{
		PartitionId: int32(partitionID),
		GlobalId:    int32(globalID),
		RaftBind:    raftBind,
		Voters:      pbVoters,
	})
	return err
}

// CallAddVoter targets the partition leader; returns ErrNotLeader if the node is not the leader.
func CallAddVoter(ctrlAddr string, globalID int32, nodeID, raftAddr string) error {
	conn, err := grpc.NewClient(ctrlAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = pb.NewDataControlClient(conn).AddVoter(ctx, &pb.AddVoterRequest{
		GlobalId: int32(globalID),
		NodeId:   nodeID,
		RaftAddr: raftAddr,
	})
	if err != nil {
		if status.Code(err) == codes.FailedPrecondition {
			return coordinator.ErrNotLeader
		}
		return err
	}
	return nil
}

// CallRemoveVoter targets the partition leader; returns ErrNotLeader if the node is not the leader.
func CallRemoveVoter(ctrlAddr string, globalID int32, nodeID string) error {
	conn, err := grpc.NewClient(ctrlAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = pb.NewDataControlClient(conn).RemoveVoter(ctx, &pb.RemoveVoterRequest{
		GlobalId: int32(globalID),
		NodeId:   nodeID,
	})
	if err != nil {
		if status.Code(err) == codes.FailedPrecondition {
			return coordinator.ErrNotLeader
		}
		return err
	}
	return nil
}

func PartitionRaftAddr(nodeRaftBaseAddr string, globalPartID int32) (string, error) {
	host, portStr, err := net.SplitHostPort(nodeRaftBaseAddr)
	if err != nil {
		return "", fmt.Errorf("split host:port %q: %w", nodeRaftBaseAddr, err)
	}
	basePort, err := strconv.Atoi(portStr)
	if err != nil {
		return "", fmt.Errorf("parse port %q: %w", portStr, err)
	}
	port := basePort + int(globalPartID)
	if port < 1 || port > 65535 {
		return "", fmt.Errorf("computed port %d out of valid range [1, 65535]", port)
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}
