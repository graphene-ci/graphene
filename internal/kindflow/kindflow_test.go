package kindflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/graphene-ci/temporal-entity/pkg/entity"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
)

// send delivers one command to the record the way a caller does: an
// update named after the command, its payload encoded as the wire has it.
func send(env *testsuite.TestWorkflowEnvironment, name string, payload any, done func(any, error)) {
	raw, err := json.Marshal(payload)
	if err != nil {
		done(nil, err)
		return
	}
	id := fmt.Sprintf("%s-%d", name, time.Now().UnixNano())
	env.UpdateWorkflow(name, id, &testsuite.TestUpdateCallback{
		OnReject:   func(err error) { done(nil, err) },
		OnComplete: func(value any, err error) { done(value, err) },
	}, map[string]any{"requestId": id, "payload": json.RawMessage(raw)})
}

// described reads the record's state while it runs.
func described(env *testsuite.TestWorkflowEnvironment) (State, error) {
	value, err := env.QueryWorkflow("describe")
	if err != nil {
		return State{}, err
	}
	var out struct{ State State }
	err = value.Get(&out)
	return out.State, err
}

// The audit command is how a change reaches the entry at once: the
// bringers are pruned to what still brings the kind, the count follows,
// and an entry nothing brings and nothing of it lives retires itself.
// A failed audit is the command's error — the caller retries it — and
// leaves the entry as it stood.
func TestAuditCommandFollowsTheBringers(t *testing.T) {
	for _, tc := range []struct {
		name     string
		bringers []string
		answer   AuditRes
		fails    bool
		want     []string
		records  int
		retired  bool
		// tries is how many times the audit was attempted: three when
		// it fails, the activity's retry policy.
		tries    int
		rejected bool
	}{
		{name: "pruned to who still brings", bringers: []string{"db", "batch"}, answer: AuditRes{BroughtBy: []string{"batch"}, Records: 3}, want: []string{"batch"}, records: 3, tries: 1},
		{name: "nothing brings it, nothing lives", bringers: []string{"db"}, want: []string{}, retired: true, tries: 1},
		{name: "a failed audit changes nothing", bringers: []string{"db"}, fails: true, tries: 3, rejected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			if err := New().Register(env); err != nil {
				t.Fatal(err)
			}
			retired, audits := 0, 0
			env.RegisterActivityWithOptions(func(context.Context, AuditReq) (AuditRes, error) {
				audits++
				if tc.fails {
					return AuditRes{}, errors.New("visibility is away")
				}
				return tc.answer, nil
			}, activity.RegisterOptions{Name: AuditActivity})
			env.RegisterActivityWithOptions(func(context.Context, string) error { retired++; return nil },
				activity.RegisterOptions{Name: RetireActivity})

			for i, p := range tc.bringers {
				env.RegisterDelayedCallback(func() {
					send(env, "bring", BringCmd{PipelineId: p}, func(_ any, err error) {
						if err != nil {
							t.Error(err)
						}
					})
				}, time.Duration(i+1)*time.Second)
			}
			var answered Res
			var refused error
			env.RegisterDelayedCallback(func() {
				send(env, "audit", AuditCmd{}, func(value any, err error) {
					refused = err
					if err != nil {
						return
					}
					raw, marshalErr := json.Marshal(value)
					if marshalErr != nil {
						t.Error(marshalErr)
						return
					}
					if err := json.Unmarshal(raw, &answered); err != nil {
						t.Error(err)
					}
				})
			}, 3*time.Second)
			env.RegisterDelayedCallback(func() { env.SignalWorkflow(entity.DeleteSignalName, nil) }, 4*time.Second)
			env.ExecuteWorkflow(string(Kind), map[string]any{"spec": Spec{Origin: OriginBrought}})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("the audit left the record unable to close: %v", err)
			}

			st, err := described(env)
			if err != nil {
				t.Fatal(err)
			}
			if audits != tc.tries || retired != map[bool]int{false: 0, true: 1}[tc.retired] {
				t.Fatalf("audits=%d retired=%d, want %d and %v", audits, retired, tc.tries, tc.retired)
			}
			if tc.rejected {
				if refused == nil || st.Records != 0 || len(st.BroughtBy) != len(tc.bringers) {
					t.Fatalf("a failed audit was not refused clean: err=%v state=%+v", refused, st)
				}
				return
			}
			if refused != nil || fmt.Sprint(answered.BroughtBy) != fmt.Sprint(tc.want) || fmt.Sprint(st.BroughtBy) != fmt.Sprint(tc.want) || st.Records != tc.records {
				t.Fatalf("err=%v answered=%+v state=%+v, want bringers %v and %d records", refused, answered, st, tc.want, tc.records)
			}
		})
	}
}

// The tick is the safety net: one audit an hour, and one that fails is
// not an error — the entry keeps its last known state and lives on.
func TestTheTickToleratesAFailedAudit(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	if err := New().Register(env); err != nil {
		t.Fatal(err)
	}
	audits := 0
	env.RegisterActivityWithOptions(func(context.Context, AuditReq) (AuditRes, error) {
		audits++
		return AuditRes{}, errors.New("visibility is away")
	}, activity.RegisterOptions{Name: AuditActivity})
	env.RegisterDelayedCallback(func() {
		send(env, "bring", BringCmd{PipelineId: "db"}, func(_ any, err error) {
			if err != nil {
				t.Error(err)
			}
		})
	}, time.Second)
	// The tick's activity is tried three times and gives up; a minute
	// later they are over.
	env.RegisterDelayedCallback(func() {
		st, err := described(env)
		if err != nil {
			t.Error(err)
		} else if audits != 3 || st.Records != 0 || len(st.BroughtBy) != 1 {
			t.Errorf("after a failed tick: audits=%d state=%+v, want the entry as it stood", audits, st)
		}
		env.SignalWorkflow(entity.DeleteSignalName, nil)
	}, auditEvery+time.Minute)
	env.ExecuteWorkflow(string(Kind), map[string]any{"spec": Spec{Origin: OriginBrought}})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("a failed tick cost the record its life: %v", err)
	}
}
