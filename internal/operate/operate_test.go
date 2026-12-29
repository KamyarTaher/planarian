package operate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"planarian/internal/agent"
	"planarian/internal/pb/clusterpb"
	"planarian/internal/pb/control/disk"
	"planarian/internal/pb/control/inside"
	"planarian/internal/pb/control/machine"
	"planarian/internal/pb/control/point"
	"planarian/internal/pb/machinepb"
	"planarian/internal/pb/planarianpb"
	"planarian/internal/slots"
	"planarian/internal/virtax"
)

// world is a stand-in for a Virtax cluster: as much of its control API as the
// operator uses for a split, over real gRPC, with machines that are entries in a
// map. What the agents in them say, the test says. The real thing is in lab/.
type world struct {
	mu       sync.Mutex
	next     int
	machines map[string]*clusterpb.Placed
	disks    map[string]*machinepb.Disk
	points   map[string]*machinepb.Point
	asked    []string
	// agent answers for the agent in a machine, started may change a machine that
	// has just been made from a point.
	agent   func(id, op string, body []byte) (any, error)
	started func(*clusterpb.Placed)
}

type (
	machines struct {
		machine.UnimplementedMachineServer
		*world
	}
	disks struct {
		disk.UnimplementedDiskServer
		*world
	}
	points struct {
		point.UnimplementedPointServer
		*world
	}
	insides struct {
		inside.UnimplementedInsideServer
		*world
	}
)

func (w *world) id(kind string) string { w.next++; return fmt.Sprintf("%s_%d", kind, w.next) }

func fits(labels map[string]string, m *machinepb.Matching) bool {
	for name, value := range m.GetLabels() {
		if labels[name] != value {
			return false
		}
	}
	return true
}

func (w *world) add(name string, labels map[string]string, bootDisk string) *clusterpb.Placed {
	worker := "worker-0"
	m := &clusterpb.Placed{
		Id: w.id("mch"), Name: name, Labels: labels, Phase: machinepb.Phase_PHASE_RUNNING, On: &worker, Made: timestamppb.Now(),
		Shape: &machinepb.Shape{Cpus: 2, Memory: 512 << 20, Devices: []*machinepb.Device{
			{Kind: &machinepb.Device_Block{Block: &machinepb.BlockDevice{Name: "boot", Disk: bootDisk}}},
			{Kind: &machinepb.Device_Net{Net: &machinepb.NetDevice{Name: "eth0", Network: "net_1"}}},
		}},
	}
	w.machines[m.Id] = m
	return m
}

func (w *world) addDisk(labels map[string]string) string {
	d := &machinepb.Disk{Id: w.id("dsk"), Labels: labels, Ready: true}
	w.disks[d.Id] = d
	return d.Id
}

func (s machines) Create(_ context.Context, q *machine.CreateRequest) (*clusterpb.Placed, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	from := q.Start.GetPoint()
	if from == nil || s.points[from.Point] == nil || s.disks[from.Disk] == nil {
		return nil, status.Error(codes.NotFound, "no such point or disk")
	}
	m := s.add(q.Described.GetName(), q.Described.GetLabels().GetLabels(), from.Disk)
	if q.On != nil {
		m.On = q.On
	} else {
		// Virtax takes the worker with the most room, which is another one.
		emptiest := "worker-9"
		m.On = &emptiest
	}
	if s.started != nil {
		s.started(m)
	}
	return proto.Clone(m).(*clusterpb.Placed), nil
}

func (s machines) Get(_ context.Context, q *machine.GetRequest) (*clusterpb.Placed, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.machines[q.Machine]; m != nil {
		return proto.Clone(m).(*clusterpb.Placed), nil
	}
	return nil, status.Error(codes.NotFound, "no such machine")
}

func (s machines) List(_ context.Context, q *machine.ListRequest) (*machine.ListAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &machine.ListAnswer{}
	for _, m := range s.machines {
		if fits(m.Labels, q.Matching) {
			out.Machines = append(out.Machines, proto.Clone(m).(*clusterpb.Placed))
		}
	}
	return out, nil
}

func (s machines) Capture(_ context.Context, q *machine.CaptureRequest) (*machinepb.Point, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := &machinepb.Point{Id: s.id("pnt"), Labels: q.Described.GetLabels().GetLabels(), Disks: []*machinepb.PointDisk{{Name: "boot", Disk: "dsk_frozen"}}}
	s.points[p.Id] = p
	return p, nil
}

func (s machines) Stop(_ context.Context, q *machine.StopRequest) (*clusterpb.Wanted, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.machines[q.Machine]; m != nil {
		m.Phase = machinepb.Phase_PHASE_STOPPED
	}
	return &clusterpb.Wanted{Machine: q.Machine}, nil
}

func (s machines) Remove(_ context.Context, q *machine.RemoveRequest) (*machine.RemoveAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.machines[q.Machine]; m == nil || m.Phase != machinepb.Phase_PHASE_STOPPED {
		return nil, status.Error(codes.FailedPrecondition, "the machine cannot do this in the phase it is in")
	}
	delete(s.machines, q.Machine)
	return &machine.RemoveAnswer{Removed: q.Machine}, nil
}

func (s disks) Copy(_ context.Context, q *disk.CopyRequest) (*machinepb.Disk, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.disks[s.addDisk(q.Described.GetLabels().GetLabels())], nil
}

func (s disks) List(_ context.Context, q *disk.ListRequest) (*disk.ListAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &disk.ListAnswer{}
	for _, d := range s.disks {
		if fits(d.Labels, q.Matching) {
			out.Disks = append(out.Disks, d)
		}
	}
	return out, nil
}

func (s disks) Remove(_ context.Context, q *disk.RemoveRequest) (*disk.RemoveAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.machines {
		if m.Shape.Devices[0].GetBlock().Disk == q.Disk {
			return nil, status.Error(codes.FailedPrecondition, "the disk is in use")
		}
	}
	delete(s.disks, q.Disk)
	return &disk.RemoveAnswer{Removed: q.Disk}, nil
}

func (s points) Ready(_ context.Context, q *point.ReadyRequest) (*machinepb.Point, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.points[q.Point], nil
}

func (s points) List(_ context.Context, q *point.ListRequest) (*point.ListAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := &point.ListAnswer{}
	for _, p := range s.points {
		if fits(p.Labels, q.Matching) {
			out.Points = append(out.Points, p)
		}
	}
	return out, nil
}

func (s points) Remove(_ context.Context, q *point.RemoveRequest) (*point.RemoveAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.points, q.Point)
	return &point.RemoveAnswer{Removed: q.Point}, nil
}

func (s insides) Call(stream grpc.BidiStreamingServer[inside.CallRequest, inside.Chunk]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	second, err := stream.Recv()
	if err != nil {
		return err
	}
	var q planarianpb.Question
	if err := proto.Unmarshal(second.GetChunk().GetBytes(), &q); err != nil {
		return err
	}
	id := first.GetStart().GetMachine()
	s.mu.Lock()
	m := s.machines[id]
	if q.Op != "status" {
		s.asked = append(s.asked, id+" "+q.Op)
	}
	s.mu.Unlock()
	if m == nil {
		return status.Error(codes.NotFound, "no such machine")
	}
	if m.Phase != machinepb.Phase_PHASE_RUNNING {
		return status.Error(codes.FailedPrecondition, "the machine cannot do this in the phase it is in")
	}
	answer, err := s.agent(id, q.Op, q.Body)
	if err != nil {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	body, _ := json.Marshal(answer)
	data, _ := proto.Marshal(&planarianpb.Answer{Body: body})
	return stream.Send(&inside.Chunk{Bytes: data})
}

func newWorld(t *testing.T) (*world, *Operator) {
	w := &world{machines: map[string]*clusterpb.Placed{}, disks: map[string]*machinepb.Disk{}, points: map[string]*machinepb.Point{}}
	server := grpc.NewServer()
	machine.RegisterMachineServer(server, machines{world: w})
	disk.RegisterDiskServer(server, disks{world: w})
	point.RegisterPointServer(server, points{world: w})
	inside.RegisterInsideServer(server, insides{world: w})
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	client, err := virtax.Connect(listener.Addr().String(), "key")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return w, &Operator{Virtax: client, Cluster: "shop", Say: t.Logf}
}

// shard adds the cluster's first shard.
func (w *world) shard() string {
	labels := map[string]string{labelCluster: "shop", labelShard: "s1"}
	return w.add("shop-s1", labels, w.addDisk(labels)).Id
}

// left says what there is now.
func (w *world) left() (machines, disks, points int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.machines), len(w.disks), len(w.points)
}

var (
	low, high = slots.Range(0, 8191), slots.Range(8192, 16383)
	whole     = agent.Status{Role: agent.OwnerRole, Owns: slots.All()}
)

// split is a cluster of one shard, and what its agent and the copy's say when it
// is split.
func splitWorld(t *testing.T, cut func() (any, error), forget error) (*world, *Operator, string) {
	w, o := newWorld(t)
	parent := w.shard()
	polls := 0
	w.agent = func(id, op string, body []byte) (any, error) {
		switch {
		case op == "status" && id == parent:
			return whole, nil
		case op == "status":
			polls++
			return agent.Status{Role: agent.FollowingRole, Following: polls > 2, Joining: "of course", Parent: parent}, nil
		case op == "prepare":
			var p agent.Plan
			_ = json.Unmarshal(body, &p)
			p.Moving = high
			return p, nil
		case op == "cut":
			return cut()
		case op == "forget":
			return struct{}{}, forget
		}
		return nil, errors.New("not asked for: " + op)
	}
	return w, o, parent
}

func TestASplitLeavesTwoMachinesAndNothingElse(t *testing.T) {
	w, o, parent := splitWorld(t, func() (any, error) { return agent.Report{Done: true, Closed: 20_000}, nil }, nil)
	report, err := o.Split(t.Context(), "", slots.Set{}, "")
	if err != nil {
		t.Fatal(err)
	}
	if machines, disks, points := w.left(); machines != 2 || disks != 2 || points != 0 {
		t.Errorf("%d machines, %d disks and %d points are left", machines, disks, points)
	}
	child := w.machines[report.Child]
	if child.Labels[labelShard] != "s2" || child.Labels[labelParent] != parent || child.Labels[labelSplit] != report.Split {
		t.Errorf("the new machine's labels are %v", child.Labels)
	}
	if slices.Contains(w.asked, parent+" forget") {
		t.Error("a split that was cut was forgotten")
	}
	if child.GetOn() != "worker-0" {
		t.Errorf("the new shard is on %s, and the old one, whose memory it has, on worker-0", child.GetOn())
	}
}

func TestASplitGoesToTheWorkerThatIsNamed(t *testing.T) {
	w, o, _ := splitWorld(t, func() (any, error) { return agent.Report{Done: true}, nil }, nil)
	report, err := o.Split(t.Context(), "s1", slots.Set{}, "worker-1")
	if err != nil {
		t.Fatal(err)
	}
	if on := w.machines[report.Child].GetOn(); on != "worker-1" || report.On != on {
		t.Errorf("it is on %s, and the report says %s", on, report.On)
	}
}

// A worker with too little memory left calls the start off. Whoever waited for
// the copy would wait in vain.
func TestASplitWithoutRoomForTheCopy(t *testing.T) {
	w, o, parent := splitWorld(t, nil, nil)
	w.started = func(m *clusterpb.Placed) {
		m.Phase = machinepb.Phase_PHASE_STOPPED
		m.CalledOff = &clusterpb.LastCalledOff{Doing: clusterpb.Doing_DOING_START, Why: "the host has too little memory for it"}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := o.Split(ctx, "s1", slots.Set{}, "")
	if err == nil || !strings.Contains(err.Error(), "too little memory") {
		t.Fatalf("it ends with %v", err)
	}
	if ctx.Err() != nil {
		t.Error("it waited until its time was over")
	}
	if machines, disks, points := w.left(); machines != 1 || disks != 1 || points != 0 {
		t.Errorf("%d machines, %d disks and %d points are left", machines, disks, points)
	}
	if !slices.Contains(w.asked, parent+" forget") {
		t.Error("the shard still waits to be split")
	}
}

func TestASplitThatTheShardCallsOff(t *testing.T) {
	w, o, _ := splitWorld(t, func() (any, error) { return agent.Report{Why: "requests were not all answered in time"}, nil }, nil)
	if _, err := o.Split(t.Context(), "", slots.Set{}, ""); err == nil || !strings.Contains(err.Error(), "goes on whole: requests") {
		t.Fatalf("it ends with %v", err)
	}
	if machines, disks, points := w.left(); machines != 1 || disks != 1 || points != 0 {
		t.Errorf("%d machines, %d disks and %d points are left", machines, disks, points)
	}
}

// As long as nobody knows whose the slots are, the copy may have them.
func TestACopyThatMayHaveTheSlotsIsNotRemoved(t *testing.T) {
	w, o, _ := splitWorld(t, func() (any, error) { return nil, errors.New("it is not decided yet") }, errors.New("the split is being handed over"))
	report, err := o.Split(t.Context(), "", slots.Set{}, "")
	if err == nil || !strings.Contains(err.Error(), "not decided") {
		t.Fatalf("it ends with %v", err)
	}
	if machines, _, _ := w.left(); machines != 2 || w.machines[report.Child] == nil {
		t.Errorf("%d machines are left", machines)
	}
}

func TestMendRemovesOnlyWhatOwnsNothing(t *testing.T) {
	w, o := newWorld(t)
	parent := w.shard()
	says := map[string]agent.Status{parent: whole}
	labelled := func(more ...string) map[string]string { return o.labels(append(more, labelShard, "s9")...) }
	add := func(labels map[string]string, change func(*clusterpb.Placed), s *agent.Status) string {
		m := w.add("shop-s9", labels, w.addDisk(labels))
		if change != nil {
			change(m)
		}
		if s != nil {
			says[m.Id] = *s
		}
		return m.Id
	}
	stopped := func(m *clusterpb.Placed) { m.Phase = machinepb.Phase_PHASE_STOPPED }
	calledOff := func(m *clusterpb.Placed) {
		m.Phase = machinepb.Phase_PHASE_STOPPED
		m.CalledOff = &clusterpb.LastCalledOff{Doing: clusterpb.Doing_DOING_START, Why: "no room"}
	}
	following := func(split string) *agent.Status {
		return &agent.Status{Role: agent.FollowingRole, Joining: split, Parent: parent}
	}
	stays := map[string]string{
		parent: "the shard",
		add(labelled(), nil, &agent.Status{Role: agent.OwnerRole, Owns: low}):                   "another shard",
		add(labelled(), nil, following("cut")):                                                  "a copy whose split was cut",
		add(labelled(), nil, nil):                                                               "one that does not answer",
		add(labelled(), stopped, nil):                                                           "a shard that somebody stopped",
		add(labelled(labelSplit, "cut", labelParent, parent), calledOff, nil):                   "a shard for which there is no room now",
		add(map[string]string{labelCluster: "other"}, nil, &agent.Status{Role: agent.CopyRole}): "another cluster's",
		add(labelled(labelSplit, "dead", labelParent, "mch_nowhere"), calledOff, nil):           "one whose parent cannot say",
	}
	goes := map[string]string{
		add(labelled(), nil, &agent.Status{Role: agent.CopyRole}):              "a copy without a part",
		add(labelled(), nil, following("dead")):                                "a copy whose split comes to nothing",
		add(labelled(labelSplit, "dead", labelParent, parent), calledOff, nil): "a copy that never started",
		add(labelled(labelTrial, "tr1"), calledOff, nil):                       "a trial that never started",
	}
	loose := w.addDisk(labelled())
	w.points["pnt_x"] = &machinepb.Point{Id: "pnt_x", Labels: labelled()}
	w.agent = func(id, op string, body []byte) (any, error) {
		switch op {
		case "status":
			if s, ok := says[id]; ok {
				return s, nil
			}
			return nil, errors.New("no answer")
		case "forget":
			var q agent.ForgetQuestion
			_ = json.Unmarshal(body, &q)
			if q.Split != "dead" || q.Machine == "" {
				return nil, errors.New("the split was handed over")
			}
			return struct{}{}, nil
		}
		return nil, errors.New("not asked for: " + op)
	}
	if err := o.Mend(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	for id, what := range stays {
		if w.machines[id] == nil {
			t.Errorf("removed: %s", what)
		}
	}
	for id, what := range goes {
		if w.machines[id] != nil {
			t.Errorf("still there: %s", what)
		}
	}
	if w.disks[loose] != nil || len(w.points) != 0 {
		t.Error("a disk of nobody or a point is still there")
	}
	if len(w.disks) != len(stays) {
		t.Errorf("%d disks for %d machines", len(w.disks), len(stays))
	}
}

// Only the operator can say that a machine is gone for good. Whatever it had
// written after it took the slots is lost then.
func TestSlotsAreTakenBackOnlyWhenTheOperatorSaysSo(t *testing.T) {
	w, o := newWorld(t)
	parent := w.shard()
	w.agent = func(_, op string, _ []byte) (any, error) {
		s := whole
		s.Handing, s.Child = "sp1", "mch_gone"
		return s, nil
	}
	if err := o.Mend(t.Context(), false); err == nil || !strings.Contains(err.Error(), "-reclaim") {
		t.Fatalf("it ends with %v", err)
	}
	if slices.Contains(w.asked, parent+" reclaim") {
		t.Fatal("the slots were taken back")
	}
	if err := o.Mend(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(w.asked, parent+" reclaim") {
		t.Fatal("the slots were not taken back")
	}
}
