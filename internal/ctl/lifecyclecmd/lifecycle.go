// Package lifecyclecmd carries the verbs that change a record's life:
// tree, delete, transfer, invoke.
package lifecyclecmd

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	"github.com/graphene-ci/graphene/internal/ctl/cmdutil"
	"github.com/graphene-ci/graphene/internal/ctl/ui"
	managementv1 "github.com/graphene-ci/graphene/pkg/proto/management/v1"
)

// targetCompletion completes <kind> then <id>.
func targetCompletion(f *cmdutil.Factory) func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
	return func(cmd *cobra.Command, args []string, _ string) ([]string, cobra.ShellCompDirective) {
		switch len(args) {
		case 0:
			return f.LiveKinds(), cobra.ShellCompDirectiveNoFileComp
		case 1:
			return f.LiveIDs(args[0]), cobra.ShellCompDirectiveNoFileComp
		}
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
}

// commandCompletion completes the COMMAND of an invoke — from the
// installation's registry, never from a list kept here.
func commandCompletion(f *cmdutil.Factory) func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
	return func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
		switch len(args) {
		case 0:
			return f.LiveKinds(), cobra.ShellCompDirectiveNoFileComp
		case 1:
			// Either "<kind> <id>" or "<kind>/<id> <command>".
			if kind, _, ok := strings.Cut(args[0], "/"); ok {
				return f.LiveCommands(kind), cobra.ShellCompDirectiveNoFileComp
			}
			return f.LiveIDs(args[0]), cobra.ShellCompDirectiveNoFileComp
		case 2:
			return f.LiveCommands(args[0]), cobra.ShellCompDirectiveNoFileComp
		}
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
}

// NewTree builds `tree`.
func NewTree(f *cmdutil.Factory) *cobra.Command {
	var includeDeleted, withFlows bool
	cmd := &cobra.Command{
		Use:   "tree [owner-ref]",
		Short: "The ownership tree under an owner; no owner — the forest's roots",
		Long: `The ownership tree under one owner: the recursive walk cascade
deletion uses, read-only — what dies with this owner. With no owner,
the roots of the forest: every record nobody owns, with its subtree.
A run's tree is always whole, deleted records included: a finished run
is history. --include-deleted does the same for any other owner.`,
		Args:              cobra.RangeArgs(0, 2),
		ValidArgsFunction: targetCompletion(f),
		RunE: func(cmd *cobra.Command, args []string) error {
			ref := ""
			if len(args) > 0 {
				var rest []string
				var err error
				ref, rest, err = cmdutil.TargetRef(args)
				if err != nil || len(rest) != 0 {
					return fmt.Errorf("usage: tree [owner-ref]")
				}
			}
			d, err := f.Dial()
			if err != nil {
				return err
			}
			resp, err := d.Resources.Tree(cmd.Context(), connect.NewRequest(&managementv1.TreeRequest{Owner: ref, IncludeDeleted: includeDeleted}))
			if err != nil {
				return err
			}
			if done, err := f.Emit(resp.Msg); done || err != nil {
				return err
			}
			roots := resp.Msg.GetRoots()
			if ref == "" {
				// The forest's roots are the installation's records; the
				// dictionary of kinds is `kinds`, and would bury them.
				kept := roots[:0]
				for _, root := range roots {
					if root.GetResource().GetKind() != "kind" {
						kept = append(kept, root)
					}
				}
				roots = kept
			}
			sortNodes(roots)
			if ref != "" {
				if _, err := fmt.Fprintln(cmdutil.Out, ui.Bold(ref)); err != nil {
					return err
				}
				if len(roots) == 0 {
					what := "nothing live is owned by " + ref
					if includeDeleted || strings.HasPrefix(ref, "run/") {
						what = "nothing was ever owned by " + ref
					}
					fmt.Fprintln(os.Stderr, ui.Gray("└─ "+what))
					return nil
				}
			}
			var lines []treeLine
			for i, root := range roots {
				lines = collectTree(lines, root, "", i == len(roots)-1, ref != "", withFlows)
			}
			width := 0
			for _, l := range lines {
				width = max(width, ui.Len(l.name))
			}
			for _, l := range lines {
				if _, err := fmt.Fprintf(cmdutil.Out, "%s  %s  %s\n", ui.Pad(l.name, width), ui.Pad(ui.Phase(l.phase), 8), ui.Gray(l.age)); err != nil {
					return err
				}
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&includeDeleted, "include-deleted", false, "keep records that finished their life (phase deleted); a run's tree always has them")
	cmd.Flags().BoolVar(&withFlows, "flows", false, "draw each record's declared edges (→ target  protocol:port  label) under it — the topology")
	return cmd
}

func sortNodes(nodes []*managementv1.TreeNode) {
	sort.SliceStable(nodes, func(i, j int) bool {
		return nodes[i].GetResource().GetRef() < nodes[j].GetResource().GetRef()
	})
}

// treeLine is one drawn node: the branch and the ref, then the columns
// that line up across the whole tree.
type treeLine struct{ name, phase, age string }

// collectTree walks a node and its subtree into lines. A root of the
// forest stands without a branch; everything under an owner hangs off one.
func collectTree(lines []treeLine, node *managementv1.TreeNode, prefix string, last, branch, withFlows bool) []treeLine {
	r := node.GetResource()
	own, inherit := "", ""
	if branch {
		own, inherit = ui.TreeGlyphs(last)
	}
	lines = append(lines, treeLine{
		name:  ui.Gray(prefix+own) + ui.Ref(r.GetRef()),
		phase: r.GetPhase(),
		age:   cmdutil.Age(r.GetStartedAt()),
	})
	if withFlows {
		// The edges hang under their source, arrows in place of branches:
		// the protocol takes the phase column, the label the age column.
		for _, f := range r.GetFlows() {
			lines = append(lines, flowLine(prefix+inherit, f))
		}
	}
	children := node.GetChildren()
	sortNodes(children)
	for i, child := range children {
		lines = collectTree(lines, child, prefix+inherit, i == len(children)-1, true, withFlows)
	}
	return lines
}

// flowLine renders one edge as a line of the tree.
func flowLine(prefix string, f *managementv1.Flow) treeLine {
	proto := f.GetProtocol()
	if f.GetPort() > 0 {
		proto += ":" + strconv.Itoa(int(f.GetPort()))
	}
	arrow := ui.Cyan("→ ")
	if f.GetVirtual() {
		arrow = ui.Gray("⇢ ")
	}
	return treeLine{name: ui.Gray(prefix) + arrow + f.GetTo(), phase: proto, age: f.GetLabel()}
}

// NewDelete builds `delete`.
func NewDelete(f *cmdutil.Factory) *cobra.Command {
	var wait bool
	cmd := &cobra.Command{
		Use:   "delete <kind> <id>",
		Short: "Signal deletion; --wait blocks until gone",
		Long: `Signal deletion: the record's finalize tears the real resource
down, then the record reaches deleted. Owned children die first.`,
		Args:              cobra.RangeArgs(1, 2),
		ValidArgsFunction: targetCompletion(f),
		RunE: func(cmd *cobra.Command, args []string) error {
			ref, rest, err := cmdutil.TargetRef(args)
			if err != nil || len(rest) != 0 {
				return fmt.Errorf("usage: delete <kind> <id>")
			}
			return runDelete(cmd.Context(), f, ref, wait)
		},
	}
	cmd.Flags().BoolVar(&wait, "wait", false, "block until the record is gone (finalize done)")
	return cmd
}

const (
	phaseDeleted = "deleted"
	runRunning   = "running"
)

// cannotBeAsked says that a record could not be read because it cannot
// answer: its workflow task is in a failed state, or the question waited
// for the task's next attempt and timed out.
func cannotBeAsked(err error) bool {
	code := connect.CodeOf(err)
	return code == connect.CodeFailedPrecondition || code == connect.CodeDeadlineExceeded
}

func runDelete(ctx context.Context, f *cmdutil.Factory, ref string, wait bool) error {
	d, err := f.Dial()
	if err != nil {
		return err
	}
	// The door's delete is idempotent — signalling nothing succeeds. A
	// person is told the truth instead: there is no such record, or its
	// life is over already. A run's life is its execution: deleting one
	// cancels it, and a finished run stays as history.
	rec, err := d.Lookup(ctx, ref)
	// A record whose workflow tasks keep failing cannot be asked what it
	// is: the door refuses the question while the record's task is in a
	// failed state, or holds it until the task's next attempt and lets it
	// time out. Its delete goes to the door all the same — the door buries
	// it — and nothing known here decides against it; what is lost is one
	// message, that it was deleted already. Every other failure to read a
	// record is reported, not deleted past.
	if err != nil && !cannotBeAsked(err) {
		return err
	}
	isRun := strings.HasPrefix(ref, "run/")
	switch {
	case err != nil: // it cannot be asked: the door answers
	case isRun && rec.GetPhase() != runRunning:
		fmt.Fprintf(cmdutil.Out, "%s: already finished (%s) — nothing to cancel, the record stays as history\n", ref, rec.GetPhase())
		return nil
	case rec.GetPhase() == phaseDeleted:
		fmt.Fprintf(cmdutil.Out, "%s: already deleted\n", ref)
		return nil
	}
	if _, err := d.Resources.Delete(ctx, connect.NewRequest(&managementv1.DeleteRequest{Ref: ref})); err != nil {
		return cmdutil.OrNoRecord(err, ref)
	}
	if !wait {
		fmt.Fprintf(cmdutil.Out, "%s: deletion signaled\n", ref)
		return nil
	}
	fmt.Fprintf(os.Stderr, "%s: deleting...\n", ref)
	for {
		resp, err := d.Resources.Get(ctx, connect.NewRequest(&managementv1.GetRequest{Ref: ref}))
		if err != nil {
			// The record is gone entirely — that is the goal.
			if connect.CodeOf(err) == connect.CodeNotFound {
				break
			}
			// One that cannot be asked is on its way out: the door is
			// burying it, which takes its grace.
			if cannotBeAsked(err) {
				resp = nil
			} else {
				return fmt.Errorf("wait: %w", err)
			}
		}
		if resp == nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(2 * time.Second):
				continue
			}
		}
		if resp.Msg.GetResource().GetPhase() == "deleted" {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	fmt.Fprintf(cmdutil.Out, "%s: deleted\n", ref)
	return nil
}

// NewTransfer builds `transfer`.
func NewTransfer(f *cmdutil.Factory) *cobra.Command {
	var keep time.Duration
	cmd := &cobra.Command{
		Use:   "transfer <kind> <id> <new-owner>",
		Short: "Give a record to a new owner; --keep bounds a stand stay",
		Long: `Ownership moves one way: you can give a record away, never take it
back. Transfer to a stand (stand/<pipelineId>) lets a resource outlive
its run; --keep bounds the stay — the stand's own timer collects it.`,
		Args:              cobra.RangeArgs(2, 3),
		ValidArgsFunction: targetCompletion(f),
		RunE: func(cmd *cobra.Command, args []string) error {
			ref, rest, err := cmdutil.TargetRef(args)
			if err != nil || len(rest) != 1 {
				return fmt.Errorf("usage: transfer <kind> <id> <new-owner>")
			}
			d, err := f.Dial()
			if err != nil {
				return err
			}
			_, err = d.Resources.Transfer(cmd.Context(), connect.NewRequest(&managementv1.TransferRequest{
				Ref:         ref,
				NewOwner:    rest[0],
				KeepSeconds: int64(keep / time.Second),
			}))
			if err != nil {
				return err
			}
			fmt.Fprintf(cmdutil.Out, "%s -> %s\n", ref, rest[0])
			return nil
		},
	}
	cmd.Flags().DurationVar(&keep, "keep", 0, "TTL under the new owner (stands only); 0 keeps until deleted")
	return cmd
}

// NewInvoke builds `invoke`.
func NewInvoke(f *cmdutil.Factory) *cobra.Command {
	var data, dataFile string
	cmd := &cobra.Command{
		Use:   "invoke <kind> <id> <command>",
		Short: "Send one of the record's own commands",
		Long: `Send a command to a record. Which commands a kind has, and what each
one takes, is the INSTALLATION's answer — ` + "`graphenectl kinds`" + ` lists them,
completion offers them, and on a terminal a command with no --data asks
for its fields.`,
		Args:              cobra.RangeArgs(2, 3),
		ValidArgsFunction: commandCompletion(f),
		RunE: func(cmd *cobra.Command, args []string) error {
			ref, rest, err := cmdutil.TargetRef(args)
			if err != nil || len(rest) != 1 {
				return fmt.Errorf("usage: invoke <kind> <id> <command>")
			}
			payload, err := cmdutil.JSONInput("data", data, dataFile)
			if err != nil {
				return err
			}
			// No payload given, a human on the other end: walk the
			// command's own schema. The client knows no fields — it
			// asks the registry what this command takes.
			if len(payload) == 0 && cmdutil.StdinIsTerminal() {
				kind, _, _ := strings.Cut(ref, "/")
				entry, err := f.KindEntryOf(cmd.Context(), kind)
				if err != nil {
					return err
				}
				for _, c := range entry.Commands {
					if c.Name != rest[0] {
						continue
					}
					if schema := cmdutil.ParseSchema(c.PayloadSchema); schema != nil {
						if payload, err = cmdutil.PromptSchema(os.Stdin, rest[0], schema); err != nil {
							return err
						}
					}
					break
				}
			}
			d, err := f.Dial()
			if err != nil {
				return err
			}
			resp, err := d.Resources.Invoke(cmd.Context(), connect.NewRequest(&managementv1.InvokeRequest{
				Ref:     ref,
				Command: rest[0],
				Payload: payload,
			}))
			if err != nil {
				return err
			}
			if done, err := f.Emit(resp.Msg); done || err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmdutil.Out, string(resp.Msg.GetResult()))
			return err
		},
	}
	cmd.Flags().StringVar(&data, "data", "", "command payload as inline JSON")
	cmd.Flags().StringVar(&dataFile, "data-file", "", "command payload from a JSON/YAML file (- for stdin)")
	return cmd
}
