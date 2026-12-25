package temporalproxy

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/siderolabs/grpc-proxy/proxy"
	_ "go.temporal.io/api/workflowservice/v1" // registers the service whose requests are read here
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/graphene-ci/graphene/internal/auth"
)

// The wall between tenants on the Temporal door. Temporal itself trusts
// whoever reaches it and takes the namespace from the REQUEST, so a token
// scoped to one namespace could name any other: another tenant's, or the
// system one, which holds the installation's own records. A caller of one
// namespace therefore speaks WorkflowService only, and every namespace its
// request names, at any depth — a workflow task's commands start and
// signal workflows elsewhere — is its own. What the wall cannot read it
// refuses.

const workflowService = protoreflect.FullName("temporal.api.workflowservice.v1.WorkflowService")

// unscoped are the calls that name no namespace and tell nothing about
// one: what an SDK asks the server when it connects.
var unscoped = map[protoreflect.Name]bool{"GetSystemInfo": true, "GetClusterInfo": true}

// ownersOnly are the calls that make or change a namespace itself. It is
// the installation's, not its tenant's.
var ownersOnly = map[protoreflect.Name]bool{"RegisterNamespace": true, "UpdateNamespace": true, "DeprecateNamespace": true}

// payloadName is user data: nothing in it is addressed to Temporal.
const payloadName = protoreflect.FullName("temporal.api.common.v1.Payload")

// walled puts the wall before the transparent handler. An installation-wide
// caller ("*") passes untouched.
func walled(next grpc.StreamHandler) grpc.StreamHandler {
	return func(srv any, ss grpc.ServerStream) error {
		p, ok := auth.FromContext(ss.Context())
		if !ok {
			return status.Error(codes.Unauthenticated, "no principal")
		}
		if p.Namespace == "*" {
			return next(srv, ss)
		}
		fullMethod, _ := grpc.MethodFromServerStream(ss)
		method, err := methodOf(fullMethod)
		if err != nil {
			return status.Error(codes.PermissionDenied, err.Error())
		}
		// The request is read before a backend is dialled: a refused call
		// never reaches Temporal.
		first := proxy.NewFrame(nil)
		if err := ss.RecvMsg(first); err != nil {
			return err
		}
		data, err := proxy.Codec().Marshal(first)
		if err != nil {
			return status.Error(codes.Internal, err.Error())
		}
		raw := data.Materialize()
		data.Free()
		if err := admit(method, raw, p.Namespace); err != nil {
			return status.Error(codes.PermissionDenied, err.Error())
		}
		return next(srv, &replay{ServerStream: ss, raw: raw})
	}
}

// methodOf finds the called method; any service but WorkflowService and
// any method this build does not know is refused.
func methodOf(fullMethod string) (protoreflect.MethodDescriptor, error) {
	refused := fmt.Errorf("%s is not open to a token of one namespace", fullMethod)
	service, name, ok := strings.Cut(strings.TrimPrefix(fullMethod, "/"), "/")
	if !ok || protoreflect.FullName(service) != workflowService || ownersOnly[protoreflect.Name(name)] {
		return nil, refused
	}
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(workflowService)
	if err != nil {
		return nil, err
	}
	sd, ok := d.(protoreflect.ServiceDescriptor)
	if !ok {
		return nil, refused
	}
	method := sd.Methods().ByName(protoreflect.Name(name))
	if method == nil {
		return nil, refused
	}
	return method, nil
}

// admit checks one request against the caller's namespace.
func admit(method protoreflect.MethodDescriptor, raw []byte, namespace string) error {
	if unscoped[method.Name()] {
		return nil
	}
	field := method.Input().Fields().ByName("namespace")
	if field == nil {
		return fmt.Errorf("%s is not open to a token of one namespace", method.Name())
	}
	typ, err := protoregistry.GlobalTypes.FindMessageByName(method.Input().FullName())
	if err != nil {
		return err
	}
	msg := typ.New()
	if err := proto.Unmarshal(raw, msg.Interface()); err != nil {
		return fmt.Errorf("%s: unreadable request: %w", method.Name(), err)
	}
	if named := msg.Get(field).String(); named != namespace {
		return fmt.Errorf("token has no access to namespace %q", named)
	}
	// DescribeNamespace finds a namespace by its id as well.
	if id := method.Input().Fields().ByName("id"); id != nil && method.Name() == "DescribeNamespace" && msg.Has(id) {
		return errors.New("a namespace is described by its name")
	}
	return ownNamespaceOnly(msg, namespace)
}

// ownNamespaceOnly walks a message for every field that names a namespace.
func ownNamespaceOnly(m protoreflect.Message, namespace string) error {
	var err error
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			if fd.MapValue().Message() != nil && fd.MapValue().Message().FullName() != payloadName {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					err = ownNamespaceOnly(mv.Message(), namespace)
					return err == nil
				})
			}
		case fd.Message() != nil:
			if fd.Message().FullName() == payloadName {
				break
			}
			if !fd.IsList() {
				err = ownNamespaceOnly(v.Message(), namespace)
				break
			}
			for i := range v.List().Len() {
				if err = ownNamespaceOnly(v.List().Get(i).Message(), namespace); err != nil {
					break
				}
			}
		case fd.Kind() == protoreflect.StringKind && !fd.IsList() && namesNamespace(fd.Name()):
			if named := v.String(); named != "" && named != namespace {
				err = fmt.Errorf("token has no access to namespace %q (%s)", named, fd.FullName())
			}
		}
		return err == nil
	})
	return err
}

// namesNamespace tells a field that names a namespace by its name:
// "namespace", "workflow_namespace", "parent_workflow_namespace".
func namesNamespace(name protoreflect.Name) bool {
	return name == "namespace" || strings.HasSuffix(string(name), "_namespace")
}

// replay hands the request already read to the proxy, and nothing after
// it: these calls have one request, and one the wall has not read must
// not follow it.
type replay struct {
	grpc.ServerStream
	raw  []byte
	sent bool
}

func (r *replay) RecvMsg(m any) error {
	if !r.sent {
		r.sent = true
		return proxy.Codec().Unmarshal(mem.BufferSlice{mem.SliceBuffer(r.raw)}, m)
	}
	err := r.ServerStream.RecvMsg(m)
	if err == nil {
		return status.Error(codes.InvalidArgument, "a second request in a call that takes one")
	}
	if errors.Is(err, io.EOF) {
		return io.EOF
	}
	return err
}
