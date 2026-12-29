// Package virtax is the part of Virtax's control API that planarian uses.
package virtax

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"planarian/internal/pb/clusterpb"
	"planarian/internal/pb/control/disk"
	"planarian/internal/pb/control/inside"
	"planarian/internal/pb/control/machine"
	"planarian/internal/pb/control/network"
	"planarian/internal/pb/control/point"
	"planarian/internal/pb/machinepb"
	"planarian/internal/pb/planarianpb"
)

// Service is the name the cluster's operator gives planarian's agent among the
// guest services.
const Service = "planarian"

// Client speaks to one cluster.
type Client struct {
	conn     *grpc.ClientConn
	machines machine.MachineClient
	disks    disk.DiskClient
	points   point.PointClient
	networks network.NetworkClient
	inside   inside.InsideClient
}

// Connect takes the address and the key as vx reads them from VIRTAX_API and
// VIRTAX_API_KEY: https://api.example.com, or a control node's address.
func Connect(api, key string) (*Client, error) {
	if api == "" || key == "" {
		return nil, errors.New("VIRTAX_API and VIRTAX_API_KEY say which cluster and who asks, as for vx; one is missing")
	}
	at, secure := strings.CutPrefix(api, "https://")
	at = strings.TrimSuffix(at, "/")
	port := "7400"
	transport := insecure.NewCredentials()
	if secure {
		port = "443"
		transport = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	if _, _, err := net.SplitHostPort(at); err != nil {
		at = net.JoinHostPort(at, port)
	}
	withKey := func(ctx context.Context) context.Context {
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+key)
	}
	conn, err := grpc.NewClient(at, grpc.WithTransportCredentials(transport),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, q, a any, c *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return next(withKey(ctx), method, q, a, c, opts...)
		}),
		grpc.WithStreamInterceptor(func(ctx context.Context, d *grpc.StreamDesc, c *grpc.ClientConn, method string, next grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return next(withKey(ctx), d, c, method, opts...)
		}))
	if err != nil {
		return nil, err
	}
	return &Client{
		conn: conn, machines: machine.NewMachineClient(conn), disks: disk.NewDiskClient(conn),
		points: point.NewPointClient(conn), networks: network.NewNetworkClient(conn), inside: inside.NewInsideClient(conn),
	}, nil
}

// Close ends the connection.
func (c *Client) Close() error { return c.conn.Close() }

// Missing says whether an error is that something does not exist.
func Missing(err error) bool { return status.Code(err) == codes.NotFound }

func described(name string, labels map[string]string) *machinepb.Described {
	return &machinepb.Described{Name: &name, Labels: &machinepb.Labels{Labels: labels}}
}

// Network makes a private network.
func (c *Client) Network(ctx context.Context, name string, labels map[string]string) (string, error) {
	made, err := c.networks.Create(ctx, &network.CreateRequest{Described: described(name, labels)})
	if err != nil {
		return "", fmt.Errorf("the network %s is not made: %w", name, err)
	}
	return made.Id, nil
}

// Networks lists the networks with these labels.
func (c *Client) Networks(ctx context.Context, labels map[string]string) ([]string, error) {
	list, err := c.networks.List(ctx, &network.ListRequest{Matching: &machinepb.Matching{Labels: labels}})
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(list.Networks))
	for _, one := range list.Networks {
		ids = append(ids, one.Id)
	}
	return ids, nil
}

// RemoveNetwork removes a network.
func (c *Client) RemoveNetwork(ctx context.Context, id string) error {
	_, err := c.networks.Remove(ctx, &network.RemoveRequest{Network: id})
	return err
}

// ImageDisk makes a disk from an OCI image and waits until it is ready.
func (c *Client) ImageDisk(ctx context.Context, image, name string, labels map[string]string) (string, error) {
	made, err := c.disks.FromImage(ctx, &disk.FromImageRequest{Image: image, Described: described(name, labels)})
	if err != nil {
		return "", fmt.Errorf("no disk is made from %s: %w", image, err)
	}
	return made.Id, c.diskReady(ctx, made.Id)
}

func (c *Client) diskReady(ctx context.Context, id string) error {
	ready, err := c.disks.Ready(ctx, &disk.ReadyRequest{Disk: id})
	if err != nil {
		return fmt.Errorf("the disk %s is not ready: %w", id, err)
	}
	if ready.Failed != nil {
		return fmt.Errorf("the disk %s never is ready: %s", id, *ready.Failed)
	}
	return nil
}

// CopyDisk makes a copy of a disk, at once, and waits until it can be used.
func (c *Client) CopyDisk(ctx context.Context, from, name string, labels map[string]string) (string, error) {
	made, err := c.disks.Copy(ctx, &disk.CopyRequest{Disk: from, Described: described(name, labels)})
	if err != nil {
		return "", fmt.Errorf("the disk %s is not copied: %w", from, err)
	}
	if made.Ready {
		return made.Id, nil
	}
	return made.Id, c.diskReady(ctx, made.Id)
}

// RemoveDisk removes a disk.
func (c *Client) RemoveDisk(ctx context.Context, id string) error {
	_, err := c.disks.Remove(ctx, &disk.RemoveRequest{Disk: id})
	return err
}

// Disks lists the disks with these labels.
func (c *Client) Disks(ctx context.Context, labels map[string]string) ([]*machinepb.Disk, error) {
	list, err := c.disks.List(ctx, &disk.ListRequest{Matching: &machinepb.Matching{Labels: labels}})
	if err != nil {
		return nil, err
	}
	return list.Disks, nil
}

// Size is how big a machine is, and may become.
type Size struct {
	CPUs, MostCPUs     uint32
	Memory, MostMemory uint64
}

// Fresh describes a machine that boots from a disk.
type Fresh struct {
	Name, Disk, Network string
	Labels              map[string]string
	Size                Size
	Command             []string
	// Config is what the agent is given.
	Config any
}

// Create makes a machine and starts it.
func (c *Client) Create(ctx context.Context, f Fresh) (string, error) {
	config, err := json.Marshal(f.Config)
	if err != nil {
		return "", err
	}
	text := string(config)
	size := &machinepb.Size{Cpus: f.Size.CPUs, Memory: f.Size.Memory}
	if f.Size.MostCPUs > 0 || f.Size.MostMemory > 0 {
		most := &machinepb.MostGiven{}
		if f.Size.MostCPUs > 0 {
			most.Cpus = &f.Size.MostCPUs
		}
		if f.Size.MostMemory > 0 {
			most.Memory = &f.Size.MostMemory
		}
		size.Most = most
	}
	restart := machinepb.WhenItEnds_WHEN_IT_ENDS_RESTART
	made, err := c.machines.Create(ctx, &machine.CreateRequest{
		Start: &machinepb.Start{From: &machinepb.Start_Oci{Oci: &machinepb.FromOci{
			Disk: f.Disk, Size: size,
			Inside: &machinepb.Inside{
				// Without arguments of our own Virtax would add the image's.
				Run:      &machinepb.Run{Command: f.Command[:1], Args: f.Command[1:], WhenItEnds: &restart},
				Services: []*machinepb.UsesService{{Service: Service, Config: &text}},
			},
		}}},
		Described: described(f.Name, f.Labels),
		Devices:   []*machinepb.Device{net0(f.Network)},
	})
	if err != nil {
		return "", fmt.Errorf("the machine %s is not made: %w", f.Name, err)
	}
	return made.Id, nil
}

func net0(network string) *machinepb.Device {
	return &machinepb.Device{Kind: &machinepb.Device_Net{Net: &machinepb.NetDevice{Name: "eth0", Network: network}}}
}

// Fork makes a machine that goes on from a point, with a disk of its own, on the
// worker that is named or else on the one with the most room. One that has not
// the point's memory reads it from the pool.
func (c *Client) Fork(ctx context.Context, from, disk, network, on, name string, labels map[string]string) (string, error) {
	q := &machine.CreateRequest{
		Start:     &machinepb.Start{From: &machinepb.Start_Point{Point: &machinepb.FromPoint{Point: from, Disk: disk}}},
		Described: described(name, labels),
		Devices:   []*machinepb.Device{net0(network)},
	}
	if on != "" {
		q.On = &on
	}
	made, err := c.machines.Create(ctx, q)
	if err != nil {
		return "", fmt.Errorf("the machine %s is not started from the point: %w", name, err)
	}
	return made.Id, nil
}

// Machine is what the cluster says of a machine.
type Machine struct {
	ID, Name, On, Network, Address, Disk, Waiting string
	// CalledOff is why Virtax gave up starting it, if it did.
	CalledOff      string
	Running        bool
	Labels         map[string]string
	CPUs, MostCPUs uint32
	Memory         uint64
	Made           time.Time
}

func machineOf(p *clusterpb.Placed) Machine {
	m := Machine{
		ID: p.Id, Name: p.Name, On: p.GetOn(), Labels: p.Labels, Waiting: p.GetWaiting(),
		Running: p.Phase == machinepb.Phase_PHASE_RUNNING, Made: p.Made.AsTime(),
	}
	if off := p.CalledOff; off != nil && p.Phase == machinepb.Phase_PHASE_STOPPED && off.Doing != clusterpb.Doing_DOING_MOVE {
		m.CalledOff = off.Why
	}
	if p.Shape != nil {
		m.CPUs, m.MostCPUs, m.Memory = p.Shape.Cpus, p.Shape.GetMost().GetCpus(), p.Shape.Memory
		for _, device := range p.Shape.Devices {
			if n := device.GetNet(); n != nil && m.Network == "" {
				m.Network, m.Address = n.Network, n.GetAddress()
			}
			if b := device.GetBlock(); b != nil && m.Disk == "" {
				m.Disk = b.Disk
			}
		}
	}
	return m
}

// Machine asks for one machine.
func (c *Client) Machine(ctx context.Context, id string) (Machine, error) {
	got, err := c.machines.Get(ctx, &machine.GetRequest{Machine: id})
	if err != nil {
		return Machine{}, err
	}
	return machineOf(got), nil
}

// Machines lists the machines with these labels.
func (c *Client) Machines(ctx context.Context, labels map[string]string) ([]Machine, error) {
	list, err := c.machines.List(ctx, &machine.ListRequest{Matching: &machinepb.Matching{Labels: labels}})
	if err != nil {
		return nil, err
	}
	out := make([]Machine, 0, len(list.Machines))
	for _, one := range list.Machines {
		out = append(out, machineOf(one))
	}
	return out, nil
}

// Resize changes how many processors a running machine has.
func (c *Client) Resize(ctx context.Context, id string, cpus uint32) error {
	_, err := c.machines.Resize(ctx, &machine.ResizeRequest{Machine: id, Cpus: &cpus})
	return err
}

// Remove stops a machine at once and removes it with its boot disk.
func (c *Client) Remove(ctx context.Context, id string) error {
	got, err := c.Machine(ctx, id)
	if err != nil {
		return err
	}
	force := true
	if _, err := c.machines.Stop(ctx, &machine.StopRequest{Machine: id, Force: &force}); err != nil {
		return err
	}
	for {
		if _, err = c.machines.Remove(ctx, &machine.RemoveRequest{Machine: id}); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the machine %s is not removed: %w", id, err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	for got.Disk != "" {
		if err = c.RemoveDisk(ctx, got.Disk); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the disk %s is not removed: %w", got.Disk, err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil
}

// Capture takes a point of a machine. The point is not ready yet.
func (c *Client) Capture(ctx context.Context, id, name string, labels map[string]string) (string, error) {
	made, err := c.machines.Capture(ctx, &machine.CaptureRequest{Machine: id, Described: described(name, labels)})
	if err != nil {
		return "", fmt.Errorf("the machine %s is not captured: %w", id, err)
	}
	return made.Id, nil
}

// PointReady waits until a point can be started from, and gives its boot disk.
func (c *Client) PointReady(ctx context.Context, id string) (string, error) {
	ready, err := c.points.Ready(ctx, &point.ReadyRequest{Point: id})
	if err != nil {
		return "", fmt.Errorf("the point %s is not ready: %w", id, err)
	}
	if ready.Failed != nil {
		return "", fmt.Errorf("the point %s never is ready: %s", id, *ready.Failed)
	}
	if len(ready.Disks) != 1 {
		return "", fmt.Errorf("the point %s has %d disks, and a shard has one", id, len(ready.Disks))
	}
	return ready.Disks[0].Disk, nil
}

// RemovePoint removes a point with its disks.
func (c *Client) RemovePoint(ctx context.Context, id string) error {
	_, err := c.points.Remove(ctx, &point.RemoveRequest{Point: id})
	return err
}

// Points lists the points with these labels.
func (c *Client) Points(ctx context.Context, labels map[string]string) ([]string, error) {
	list, err := c.points.List(ctx, &point.ListRequest{Matching: &machinepb.Matching{Labels: labels}})
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(list.Points))
	for _, one := range list.Points {
		ids = append(ids, one.Id)
	}
	return ids, nil
}

// Ask puts a question to the agent in a machine, by way of the control API.
func (c *Client) Ask(ctx context.Context, id, op string, body, answer any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	question, err := proto.Marshal(&planarianpb.Question{Op: op, Body: data})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := c.inside.Call(ctx)
	if err != nil {
		return err
	}
	for _, message := range []*inside.CallRequest{
		{Request: &inside.CallRequest_Start{Start: &inside.CallStart{Machine: id, Service: Service, Method: planarianpb.Agent_Ask_FullMethodName}}},
		{Request: &inside.CallRequest_Chunk{Chunk: &inside.Chunk{Bytes: question}}},
	} {
		if err := stream.Send(message); err != nil && err != io.EOF {
			return err
		}
	}
	_ = stream.CloseSend()
	chunk, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("the agent in %s: %w", id, err)
	}
	var got planarianpb.Answer
	if err := proto.Unmarshal(chunk.Bytes, &got); err != nil {
		return err
	}
	if answer == nil {
		return nil
	}
	return json.Unmarshal(got.Body, answer)
}
