package agent

import (
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"planarian/internal/handover"
	"planarian/internal/slots"
)

func TestTheRecordOutlivesAWriteCutShort(t *testing.T) {
	s := store{filepath.Join(t.TempDir(), "dir", "record")}
	if _, found, err := s.read(); found || err != nil {
		t.Fatalf("there is a record before any was written: %v", err)
	}
	made := func(epoch uint64) record {
		return record{
			Machine: "mch_a", Owns: []slots.Claim{{Slots: slots.Range(3, 900), Machine: "mch_a", Epoch: epoch}},
			Split: &splitRecord{ID: "s", Mark: handover.Given, Epoch: epoch},
		}
	}
	for epoch := uint64(1); epoch < 60; epoch++ {
		if err := s.write(made(epoch)); err != nil {
			t.Fatal(err)
		}
		whole, err := os.ReadFile(s.path)
		if err != nil {
			t.Fatal(err)
		}
		if got, _, err := s.read(); err != nil || !reflect.DeepEqual(got, made(epoch)) {
			t.Fatalf("%+v came back as %+v, %v", made(epoch), got, err)
		}
		// The next write stops anywhere: what it had not reached is as it was.
		if err := s.write(made(epoch + 1)); err != nil {
			t.Fatal(err)
		}
		next, err := os.ReadFile(s.path)
		if err != nil {
			t.Fatal(err)
		}
		cut := append([]byte(nil), whole...)
		for at := range next {
			if next[at] != whole[at] && rand.IntN(3) > 0 {
				cut[at] = next[at]
			}
		}
		if err := os.WriteFile(s.path, cut, 0o600); err != nil {
			t.Fatal(err)
		}
		got, found, err := s.read()
		if err != nil || !found || got.Owns[0].Epoch != epoch {
			t.Fatalf("after a write cut short the record is %+v, %v", got, err)
		}
	}
}
