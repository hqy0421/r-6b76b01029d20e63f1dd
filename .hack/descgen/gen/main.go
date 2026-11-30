// Offline protoc replacement for environments without the protoc binary.
//
// It loads the compiled-in FileDescriptorProtos of the internal proto
// package, applies the schema additions required by the range-read
// feature by mutating the descriptors directly, and feeds the result to
// protoc-gen-go through the standard plugin protocol.
//
// The committed .proto files remain the source of truth for humans;
// this tool keeps their generated output in sync until a protoc binary
// is available for `task generate:proto`. It is idempotent: additions
// already present in the descriptor are skipped.
package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"

	store "github.com/glebziz/fs_db/internal/proto"
)

func main() {
	plugin := os.Getenv("PROTOC_GEN_GO")
	if plugin == "" {
		plugin = "/tmp/fsbin/protoc-gen-go"
	}

	files := map[string]*descriptorpb.FileDescriptorProto{}
	collect(store.File_store_service_proto, files)
	collect(store.File_error_proto, files)

	svc := mustFile(files, "store_service.proto")
	addRangeMessages(svc)
	extendGetFileV2(svc)

	errFile := mustFile(files, "error.proto")
	addInvalidRangeErrorCode(errFile)

	req := &pluginpb.CodeGeneratorRequest{
		FileToGenerate: []string{"store_service.proto", "error.proto"},
		ProtoFile:      mapVals(files),
	}

	resp, err := runPlugin(mustMarshal(req), plugin)
	if err != nil {
		panic(err)
	}
	if resp.Error != nil {
		panic("plugin error: " + resp.GetError())
	}

	for _, gf := range resp.File {
		name := filepath.Base(gf.GetName())
		path := filepath.Join(repoRoot(), "internal", "proto", name)
		err = os.WriteFile(path, []byte(gf.GetContent()), 0o644)
		if err != nil {
			panic(err)
		}
		fmt.Println("generated", filepath.Join("internal", "proto", name))
	}
}

func addInvalidRangeErrorCode(f *descriptorpb.FileDescriptorProto) {
	for _, e := range f.EnumType {
		if e.GetName() != "ErrorCode" {
			continue
		}
		for _, v := range e.Value {
			if v.GetName() == "ErrInvalidRange" {
				return
			}
		}
		e.Value = append(e.Value, &descriptorpb.EnumValueDescriptorProto{
			Name:   proto.String("ErrInvalidRange"),
			Number: proto.Int32(5),
		})
	}
}

func addRangeMessages(f *descriptorpb.FileDescriptorProto) {
	if findMessage(f, "Range") != nil {
		return
	}

	f.MessageType = append(f.MessageType,
		&descriptorpb.DescriptorProto{
			Name: proto.String("Range"),
			Field: []*descriptorpb.FieldDescriptorProto{
				{
					Name:     proto.String("offset"),
					Number:   proto.Int32(1),
					Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
					Type:     descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
					JsonName: proto.String("offset"),
				},
				{
					Name:     proto.String("length"),
					Number:   proto.Int32(2),
					Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
					Type:     descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
					JsonName: proto.String("length"),
				},
			},
		},
		&descriptorpb.DescriptorProto{
			Name: proto.String("RangeChunk"),
			Field: []*descriptorpb.FieldDescriptorProto{
				{
					Name:     proto.String("range"),
					Number:   proto.Int32(1),
					Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
					Type:     descriptorpb.FieldDescriptorProto_TYPE_UINT32.Enum(),
					JsonName: proto.String("range"),
				},
				{
					Name:     proto.String("chunk"),
					Number:   proto.Int32(2),
					Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
					Type:     descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum(),
					JsonName: proto.String("chunk"),
				},
			},
		},
		&descriptorpb.DescriptorProto{
			Name: proto.String("Ranges"),
			Field: []*descriptorpb.FieldDescriptorProto{
				{
					Name:     proto.String("ranges"),
					Number:   proto.Int32(1),
					Label:    descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(),
					Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
					TypeName: proto.String(".store.Range"),
					JsonName: proto.String("ranges"),
				},
			},
		},
	)
}

func extendGetFileV2(f *descriptorpb.FileDescriptorProto) {
	reqMsg := findMessage(f, "GetFileV2Request")
	if findOneofField(reqMsg, "ranges") == nil {
		reqMsg.Field = append(reqMsg.Field, &descriptorpb.FieldDescriptorProto{
			Name:       proto.String("ranges"),
			Number:     proto.Int32(3),
			Label:      descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type:       descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
			TypeName:   proto.String(".store.Ranges"),
			JsonName:   proto.String("ranges"),
			OneofIndex: dataOneofIndex(reqMsg),
		})
	}

	respMsg := findMessage(f, "GetFileV2Response")
	if findOneofField(respMsg, "range_chunk") == nil {
		respMsg.Field = append(respMsg.Field, &descriptorpb.FieldDescriptorProto{
			Name:       proto.String("range_chunk"),
			Number:     proto.Int32(3),
			Label:      descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type:       descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
			TypeName:   proto.String(".store.RangeChunk"),
			JsonName:   proto.String("rangeChunk"),
			OneofIndex: dataOneofIndex(respMsg),
		})
	}
}

func dataOneofIndex(m *descriptorpb.DescriptorProto) *int32 {
	for i, d := range m.OneofDecl {
		if d.GetName() == "data" {
			return proto.Int32(int32(i))
		}
	}
	idx := int32(len(m.OneofDecl))
	m.OneofDecl = append(m.OneofDecl, &descriptorpb.OneofDescriptorProto{
		Name: proto.String("data"),
	})
	return proto.Int32(idx)
}

func mustFile(files map[string]*descriptorpb.FileDescriptorProto, name string) *descriptorpb.FileDescriptorProto {
	if f := files[name]; f != nil {
		return f
	}
	panic("file descriptor not found: " + name)
}

func findMessage(f *descriptorpb.FileDescriptorProto, name string) *descriptorpb.DescriptorProto {
	for _, m := range f.MessageType {
		if m.GetName() == name {
			return m
		}
	}
	return nil
}

func findOneofField(m *descriptorpb.DescriptorProto, name string) *descriptorpb.FieldDescriptorProto {
	for _, fld := range m.Field {
		if fld.GetName() == name {
			return fld
		}
	}
	return nil
}

func collect(fd protoreflect.FileDescriptor, seen map[string]*descriptorpb.FileDescriptorProto) {
	name := string(fd.Path())
	if seen[name] != nil {
		return
	}

	imports := fd.Imports()
	for i := range imports.Len() {
		collect(imports.Get(i).FileDescriptor, seen)
	}

	seen[name] = protodesc.ToFileDescriptorProto(fd)
}

func mapVals(m map[string]*descriptorpb.FileDescriptorProto) []*descriptorpb.FileDescriptorProto {
	out := make([]*descriptorpb.FileDescriptorProto, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	return out
}

func mustMarshal(msg proto.Message) []byte {
	raw, err := proto.Marshal(msg)
	if err != nil {
		panic(err)
	}
	return raw
}

func runPlugin(req []byte, bin string) (*pluginpb.CodeGeneratorResponse, error) {
	cmd := exec.Command(bin)
	cmd.Stdin = bytes.NewReader(req)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	raw, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("run plugin: %w: %s", err, stderr.String())
	}

	var resp pluginpb.CodeGeneratorResponse
	err = proto.Unmarshal(raw, &resp)
	if err != nil {
		return nil, fmt.Errorf("unmarshal response: %w", err)
	}
	return &resp, nil
}

func repoRoot() string {
	wd, err := os.Getwd()
	if err != nil {
		panic(err)
	}
	return wd
}
