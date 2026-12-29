// broken takes protections out of the agent and of the operator's program, one at
// a time, in a copy of the source, and runs the tests that ought to notice. A
// test that passes all the same proves nothing.
package main

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
)

// mistake is one: file is where, seen from internal/agent.
type mistake struct {
	what, file, old, new, tests string
}

var mistakes = []mistake{
	{"a copy joins whatever its server has done", "split.go",
		"untouched := at.ID == f.id && at.Offset == f.offset", "untouched := true", "WentOnByItself"},
	{"a copy joins though the parent did not stand still", "freeze.go",
		"case was != Frozen || f == nil:", "case was == Starting:", "WentOnByItself"},
	{"a copy joins however old the capture is", "freeze.go",
		"case time.Since(f.at) > pauseHolds:", "case false:", "WentOnByItself"},
	{"a full copy is let through", "split.go",
		`if strings.HasPrefix(line, "+FULLRESYNC") {`, "if false {", "FullCopyIsRefused"},
	{"a copy goes on as the parent", "freeze.go",
		"a.role, a.why = CopyRole, \"it is a copy of \"+parent.Machine\n", "a.why = \"\"\n\ta.role = OwnerRole\n\tif machine != \"\" {\n\t\ta.freeze = nil\n\t\ta.rebuildLocked()\n\t\treturn\n\t}\n", "NobodyAskedFor"},
	{"an agent takes its parent's record for its own", "agent.go",
		"case kept.Machine != machine:", "case false:", "NobodyAskedFor"},
	{"a copy waits for a parent that forgot it", "split.go",
		"if errors.As(err, &said) {", "if false && errors.As(err, &said) {", "ParentForgot"},
	{"the parent does not write down that it gives", "split.go",
		"r.Split = &splitRecord{\n\t\t\t\t\tID: s.plan.ID, Moving: s.moving, Epoch: s.plan.Epoch, Mark: handover.Given, Child: s.other,\n\t\t\t\t}",
		"_ = s.other", "AnAgentMayEnd"},
	{"the child does not write down that it takes", "split.go",
		"r.Owns = []slots.Claim{{Slots: s.moving, Machine: a.self.Machine, Epoch: s.plan.Epoch}}", "_ = r", "AnAgentMayEnd"},
	{"a client that waits for a key is left waiting", "split.go",
		"for _, s := range waiting {\n\t\t\t\ta.unblock(s)\n\t\t\t}", "_ = waiting", "OpenCommands"},
	{"a transaction of slots that went is done", "session.go",
		"v, t := s.a.gate.enter(uint16(slot))\n\t\tswitch v {\n\t\tcase serve:\n\t\t\treturn s.forward(c, entry{kind: pass, slot: int32(slot)})",
		"v, t := s.a.gate.enter(uint16(slot))\n\t\tswitch v {\n\t\tcase serve, away:\n\t\t\treturn s.forward(c, entry{kind: pass, slot: -1})", "OpenCommands"},
	{"keys of the other half are listed", "session.go",
		"case e.filter != asIs && s.a.foreign.Load():", "case false:", "OtherHalf"},
	{"the slots are not closed before they are offered", "agent.go",
		"case a.split != nil && a.split.moving.Has(slot) && !a.split.parentServes():\n\t\t\tt.verdict[slot] = hold",
		"case false:\n\t\t\tt.verdict[slot] = hold", "AgainAndAgain|AnAgentMayEnd"},
	{"a shard forgets how it was born once it is split itself", "split.go",
		"if role != Starting && born == q.Split {", "if _ = born; a.record.Split != nil && a.record.Split.ID == q.Split {", "HowItWasBorn"},
	{"a capture does not wait for a hand-over", "freeze.go",
		"if a.split == nil || a.split.child || a.split.parent.Step == handover.Offering {", "if a.split == nil || a.split.parent.Step != handover.Over {", "ACaptureWaits"},
	{"a hand-over goes on in a copy", "split.go",
		"if a.split != s {\n\t\treturn false\n\t}\n\tnext := a.record", "next := a.record", "NoHandOverGoesOn"},
	{"a split that was cut is forgotten", "split.go",
		"case kept != nil && kept.ID == id:", "case kept != nil && kept.ID == id && false:", "ThatWasCut"},
	{"a purge is over though slots went meanwhile", "split.go",
		"over := a.role == OwnerRole && a.who.Owned(a.self.Machine) == own", "over := true", "DuringAPurge"},
	{"the agent waits for a client that does not read", "sink.go",
		"_ = k.to.SetWriteDeadline(time.Now().Add(takesAtOnce))", "_ = k.to.SetWriteDeadline(time.Time{})", "ASleeper"},
	{"listeners stay where their channel is no more", "split.go",
		"a.sendListenersLocked(s.moving)", "_ = s", "ListenersOfAChannel"},
	{"the operator waits for a copy that never starts", "../operate/operate.go",
		"if err != nil && turn%20 == 0 {", "if false && turn > 0 {", "WithoutRoom"},
	{"a copy that may have the slots is removed", "../operate/operate.go",
		"case report.Child != \"\" && forgot == nil:", "case report.Child != \"\" && forgot != ctx.Err():", "MayHaveTheSlots"},
	{"mend removes a copy without asking the shard", "../operate/operate.go",
		"if split == \"\" || parent == \"\" || o.Virtax.Ask(ctx, parent, \"forget\", agent.ForgetQuestion{Split: split, Machine: id}, nil) != nil {",
		"if split == \"\" || parent == \"\" {", "MendRemovesOnly"},
	{"mend takes slots back that nobody said were lost", "../operate/operate.go",
		"case !reclaim:", "case !reclaim && s.Error != \"\":", "TakenBack"},
}

func main() {
	// Without a server the tests are passed over, and nothing would be noticed.
	if os.Getenv("VALKEY_SERVER") == "" {
		if _, err := exec.LookPath("valkey-server"); err != nil {
			fmt.Fprintln(os.Stderr, "this needs a valkey-server, on the PATH or named in VALKEY_SERVER")
			os.Exit(2)
		}
	}
	missed := 0
	var mu sync.Mutex
	var wait sync.WaitGroup
	room := make(chan struct{}, 4)
	for _, m := range mistakes {
		wait.Add(1)
		go func() {
			defer wait.Done()
			room <- struct{}{}
			defer func() { <-room }()
			noticed, how := try(m)
			mu.Lock()
			defer mu.Unlock()
			if !noticed {
				missed++
			}
			fmt.Printf("%-8s %s%s\n", map[bool]string{true: "noticed", false: "MISSED"}[noticed], m.what, how)
		}()
	}
	wait.Wait()
	fmt.Printf("%d of %d noticed\n", len(mistakes)-missed, len(mistakes))
	if missed > 0 {
		os.Exit(1)
	}
}

func try(m mistake) (noticed bool, how string) {
	dir, err := os.MkdirTemp("", "broken")
	if err != nil {
		return false, ": " + err.Error()
	}
	defer os.RemoveAll(dir)
	if err := copyTree(".", dir); err != nil {
		return false, ": " + err.Error()
	}
	path := filepath.Join(dir, "internal", "agent", m.file)
	pack := "./internal/" + filepath.Base(filepath.Dir(path))
	source, err := os.ReadFile(path)
	if err != nil {
		return false, ": " + err.Error()
	}
	if bytes.Count(source, []byte(m.old)) != 1 {
		return false, ": the source has changed, and this mistake no longer fits it"
	}
	if err := os.WriteFile(path, bytes.Replace(source, []byte(m.old), []byte(m.new), 1), 0o600); err != nil {
		return false, ": " + err.Error()
	}
	build := exec.Command("go", "vet", pack)
	build.Dir = dir
	if out, err := build.CombinedOutput(); err != nil {
		return false, ": it does not build: " + string(out)
	}
	test := exec.Command("go", "test", "-count=1", "-timeout=60s", "-run", m.tests, pack)
	test.Dir = dir
	out, err := test.CombinedOutput()
	if err == nil {
		return false, " (the tests pass)"
	}
	// Do not score a tool failure (e.g. a failed link) as a detected mutation.
	// A deadlock can trigger Go's test timeout before it emits a FAIL line.
	if !bytes.Contains(out, []byte("--- FAIL: Test")) && !bytes.Contains(out, []byte("panic: ")) {
		return false, ": test runner failed: " + string(out)
	}
	for line := range strings.Lines(string(out)) {
		if strings.Contains(line, "_test.go:") && !strings.Contains(line, "every answer fits") {
			detail := strings.TrimSpace(line)
			if filepath.IsAbs(detail) {
				detail = filepath.Base(detail)
			}
			return true, ": " + detail[:min(len(detail), 110)]
		}
	}
	return true, ""
}

func copyTree(from, to string) error {
	return filepath.WalkDir(from, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name := d.Name(); path != "." && (name == "bin" || name == ".git" || name == "proto") {
				return filepath.SkipDir
			}
			return os.MkdirAll(filepath.Join(to, path), 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, path), data, 0o600)
	})
}
