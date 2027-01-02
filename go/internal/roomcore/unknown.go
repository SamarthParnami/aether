package roomcore

import "google.golang.org/protobuf/reflect/protoreflect"

// HasUnknown reports whether m, or any message nested in it, carries unknown fields (a field number
// the schema lacks, or a known number with the wrong wire type).
func HasUnknown(m protoreflect.Message) bool {
	if !m.IsValid() {
		return false
	}
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, e protoreflect.Value) bool {
					found = HasUnknown(e.Message())
					return !found
				})
			}
		case fd.IsList():
			if fd.Message() != nil {
				for i := range v.List().Len() {
					if found = HasUnknown(v.List().Get(i).Message()); found {
						break
					}
				}
			}
		case fd.Message() != nil:
			found = HasUnknown(v.Message())
		}
		return !found
	})
	return found
}
